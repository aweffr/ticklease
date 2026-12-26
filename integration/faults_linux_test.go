package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
	"github.com/aweffr/ticklease/drivers/postgres"
)

// Never stop the server behind POSTGRES_DSN. Every destructive operation here
// targets an initdb cluster in this test's private directory and socket.
func TestPostgresFaults(t *testing.T) {
	bin := os.Getenv("TICKLEASE_PGBIN")
	if bin == "" {
		t.Skip("set TICKLEASE_PGBIN to a directory containing initdb and pg_ctl")
	}
	dir := t.TempDir()
	data := filepath.Join(dir, "data")
	log := filepath.Join(dir, "postgres.log")
	run := func(tool string, args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(bin, tool), args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v: %s", tool, err, out)
		}
	}
	run("initdb", "-D", data, "-U", "postgres", "-A", "trust", "--no-locale")
	// Disable TCP and keep the socket private. No production credentials.
	f, err := os.OpenFile(filepath.Join(data, "postgresql.conf"), os.O_APPEND|os.O_WRONLY, 0600)
	check(t, err)
	_, err = fmt.Fprintf(f, "\nlisten_addresses = ''\nunix_socket_directories = '%s'\n", strings.ReplaceAll(dir, "'", "''"))
	check(t, err)
	check(t, f.Close())
	up := func() { run("pg_ctl", "-D", data, "-l", log, "-w", "start") }
	up()
	t.Cleanup(func() { run("pg_ctl", "-D", data, "-m", "fast", "-w", "stop") })
	dsn := "host=" + dir + " user=postgres database=postgres sslmode=disable"
	db, err := sql.Open("pgx", dsn)
	check(t, err)
	t.Cleanup(func() { db.Close() })
	source := postgres.NewSQL(db, postgres.WithListenerDSN(dsn))
	cfg := tl.Config{Lease: 2 * time.Second, PollInterval: 100 * time.Millisecond, WorkerID: "shared"}
	node := func(t *testing.T, job tl.Job) *tl.Scheduler {
		s, err := tl.New(source, cfg)
		check(t, err)
		check(t, s.Register(job))
		return s
	}
	migrate, err := tl.New(source, cfg)
	check(t, err)
	check(t, migrate.Migrate(t.Context()))
	for _, mode := range []string{"kill", "hang", "short_pause"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			job := tl.Job{Name: mode, MaxAttempts: 2, RetryDelay: 100 * time.Millisecond, Handler: func(context.Context, tl.Task) error { return nil }}
			survivor := node(t, job)
			id, err := survivor.Enqueue(ctx, tl.Request{Job: mode, Key: "victim"})
			check(t, err)
			exe, err := os.Executable()
			check(t, err)
			cmd := exec.CommandContext(ctx, exe, "-test.run=^TestFaultWorker$")
			cmd.Env = append(os.Environ(), "TL_VICTIM_DSN="+dsn, "TL_VICTIM_JOB="+mode)
			var logs strings.Builder
			cmd.Stderr = &logs
			input, err := cmd.StdinPipe()
			check(t, err)
			ready, err := cmd.StdoutPipe()
			check(t, err)
			check(t, cmd.Start())
			defer func() {
				if cmd.ProcessState == nil {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			}()
			var signal [1]byte
			_, err = ready.Read(signal[:])
			check(t, err)
			if signal[0] != '!' {
				t.Fatal("worker not ready")
			}
			now := time.Now()
			if mode == "kill" {
				check(t, cmd.Process.Kill())
				if cmd.Wait() == nil {
					t.Fatal("SIGKILL not delivered")
				}
			} else {
				check(t, cmd.Process.Signal(syscall.SIGSTOP))
			}
			before, err := survivor.GetRun(ctx, id)
			check(t, err)
			if before.Status != tl.StatusRunning || before.Attempt != 1 {
				t.Fatal(before)
			}
			start(t, survivor)
			if mode == "short_pause" {
				time.Sleep(400 * time.Millisecond)
			} else {
				finished(t, survivor, id, "succeeded", "expired", "succeeded")
				history, err := survivor.Attempts(ctx, id)
				check(t, err)
				if history[1].StartedAt.Before(before.AvailableAt) {
					t.Fatal("premature takeover")
				}
				t.Logf("%s: takeover after %s, second claim %s past expiry", mode, time.Since(now), history[1].StartedAt.Sub(before.AvailableAt))
			}
			snapshot, err := survivor.Attempts(ctx, id)
			check(t, err)
			if mode != "kill" {
				if mode == "hang" {
					time.Sleep(max(0, 3*time.Second-time.Since(now)))
				}
				check(t, cmd.Process.Signal(syscall.SIGCONT))
				check(t, input.Close())
				if err := cmd.Wait(); err != nil {
					t.Fatalf("resumed process: %v %s", err, logs.String())
				}
				// The resumed heartbeat may notice expiry before the stale
				// result reaches SQL. In either order, durable history must not change.
				if mode == "hang" && !strings.Contains(logs.String(), "resumed stale handler") {
					t.Fatal("handler never resumed")
				}
			}
			if mode == "short_pause" {
				finished(t, survivor, id, "succeeded", "succeeded")
			} else {
				finished(t, survivor, id, "succeeded", "expired", "succeeded")
			}
			history, err := survivor.Attempts(ctx, id)
			check(t, err)
			if mode == "hang" && !slices.Equal(history, snapshot) {
				t.Fatalf("late write changed attempts: before=%+v after=%+v", snapshot, history)
			}
			t.Logf("%s: durable attempts %+v", mode, history)
		})
	}
	t.Run("database_crash", func(t *testing.T) {
		ctx := t.Context()
		entered := make(chan struct{})
		lost := make(chan struct{})
		job := tl.Job{Name: "outage", MaxAttempts: 2, RetryDelay: 100 * time.Millisecond, Handler: func(ctx context.Context, task tl.Task) error {
			if task.Attempt == 1 && string(task.Payload) == "active" {
				close(entered)
				<-ctx.Done()
				close(lost)
				return ctx.Err()
			}
			return nil
		}}
		var logs strings.Builder
		cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
		s := node(t, job)
		for name, limit := range map[string]time.Duration{"always": 0, "fresh": 500 * time.Millisecond} {
			check(t, s.Register(tl.Job{Name: name, Cron: "@every 1h", CronMaxLateness: limit, Handler: job.Handler}))
		}
		stop := start(t, s)
		healthy := func() bool { return s.Stats().NotifyState == tl.NotifyHealthy }
		eventually(t, healthy)
		id, err := s.Enqueue(ctx, tl.Request{Job: job.Name, Key: "committed", Payload: []byte("active")})
		check(t, err)
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("no first claim")
		}
		// Set identical due times inside the outage, one with a grace limit.
		clock, err := s.Now(ctx)
		check(t, err)
		at := clock.Add(time.Second).UnixMilli()
		_, err = db.ExecContext(ctx, "UPDATE tl_schedules SET next_ms=$1 WHERE name IN ('always','fresh')", at)
		check(t, err)
		down := time.Now()
		run("pg_ctl", "-D", data, "-w", "-m", "immediate", "stop")
		eventually(t, func() bool { return !healthy() })
		req := tl.Request{Job: job.Name, Key: "uncommitted"}
		if _, err = s.Enqueue(ctx, req); err == nil {
			t.Fatal("enqueue succeeded offline")
		} else {
			t.Logf("offline enqueue: %v", err)
		}
		select {
		case <-lost:
		case <-time.After(4 * time.Second):
			t.Fatal("heartbeat loss did not cancel handler")
		}
		time.Sleep(max(0, 2500*time.Millisecond-time.Since(down)))
		up()
		restart := time.Now()
		finished(t, s, id, "succeeded", "expired", "succeeded")
		eventually(t, func() bool {
			var advanced int
			check(t, db.QueryRowContext(ctx, "SELECT count(*) FROM tl_schedules WHERE name IN ('always','fresh') AND next_ms=$1", at+time.Hour.Milliseconds()).Scan(&advanced))
			return advanced == 2
		})
		for name, want := range map[string]int{"fresh": 0, "always": 1} {
			list, e := s.Runs(ctx, name, 10)
			check(t, e)
			if len(list) != want || (want == 1 && list[0].ScheduledAt.UnixMilli() != at) {
				t.Fatalf("unexpected recovery for %s: %+v", name, list)
			}
			t.Logf("Cron %s after restart: %d runs", name, len(list))
		}
		runs, err := s.Runs(ctx, job.Name, 10)
		check(t, err)
		if len(runs) != 1 {
			t.Fatalf("unexpected committed runs: %+v", runs)
		}
		eventually(t, healthy)
		t.Logf("verified reconnect in %v, stats=%+v", time.Since(restart), s.Stats())
		if s.Stats().ReconnectAttempts == 0 {
			t.Fatal("listener never reconnected")
		}
		retryID, err := s.Enqueue(ctx, req)
		check(t, err)
		finished(t, s, retryID, "succeeded", "succeeded")
		stop()
		text := logs.String()
		t.Log(text)
		if strings.Contains(text, dir) || strings.Count(text, "ticklease: dispatch") > 1 || !strings.Contains(text, "mode restored") {
			t.Fatal("unsafe or unbounded outage logs")
		}
	})
}

// The parent stops this whole process, including the heartbeat and listener.
// After the long pause it deliberately tries to overwrite its successor.
func TestFaultWorker(t *testing.T) {
	dsn := os.Getenv("TL_VICTIM_DSN")
	if dsn == "" {
		t.Skip("subprocess only")
	}
	db, err := sql.Open("pgx", dsn)
	check(t, err)
	defer db.Close()
	s, err := tl.New(postgres.NewSQL(db, postgres.WithListenerDSN(dsn)), tl.Config{Lease: 2 * time.Second, WorkerID: "shared"})
	check(t, err)
	job := os.Getenv("TL_VICTIM_JOB")
	done := make(chan struct{})
	check(t, s.Register(tl.Job{Name: job, Handler: func(context.Context, tl.Task) error {
		defer close(done)
		fmt.Print("!")
		var b [1]byte
		_, _ = os.Stdin.Read(b[:])
		if job == "hang" {
			fmt.Fprintln(os.Stderr, "resumed stale handler")
			return tl.Permanent(errors.New("stale write"))
		}
		return nil
	}}))
	stop := start(t, s)
	<-done
	stop()
}
