package integration_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
	"github.com/aweffr/ticklease/drivers/postgres"
	_ "github.com/go-sql-driver/mysql"
)

// Use disposable databases. Each test creates a new job name and leaves its
// history in place so a failed run can be inspected without reproducing it.
type backend struct {
	driver, env string
	dialect     string
}

func (b backend) source(db *sql.DB) tl.Database {
	if b.driver == "pgx" {
		return postgres.NewSQL(db, postgres.WithListenerDSN(os.Getenv(b.env)))
	}
	return tl.MySQL(db)
}

var databases = []backend{
	{"mysql", "MYSQL_DSN", "mysql"},
	{"pgx", "POSTGRES_DSN", "postgres"},
}

type fixture struct {
	backend
	db   *sql.DB
	name string
}

func TestDatabases(t *testing.T) {
	for _, b := range databases {
		t.Run(b.driver, func(t *testing.T) {
			want := os.Getenv("TICKLEASE_EXPECT_" + strings.ToUpper(string(b.dialect)))
			if os.Getenv(b.env) == "" {
				if want != "" {
					t.Fatalf("expected %s %s but %s is empty", b.dialect, want, b.env)
				}
				t.Skipf("set %s to run integration tests", b.env)
			}
			t.Parallel()
			db, err := sql.Open(b.driver, os.Getenv(b.env))
			check(t, err)
			t.Cleanup(func() { db.Close() })
			var version string
			check(t, db.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
			if want != "" && !strings.HasPrefix(strings.TrimPrefix(version, "PostgreSQL "), want+".") {
				t.Fatalf("expected %s %s, got %s", b.dialect, want, version)
			}
			t.Logf("verified server %s %s", b.dialect, version)
			s, err := tl.New(b.source(db), tl.Config{})
			check(t, err)
			check(t, s.Migrate(t.Context()))
			check(t, s.Migrate(t.Context()))
			run := func(name string, test func(*testing.T, fixture)) {
				t.Run(name, func(t *testing.T) {
					test(t, fixture{b, db, "test-" + strings.ToLower(rand.Text())})
				})
			}
			run("competing_replicas", contention)
			run("blocked_candidate", blockedCandidate)
			run("incomplete_schema", incompleteSchema)
			run("cron", cron)
			run("schedule_versions", versionedSchedule)
			run("max_lateness", maxLateness)
			run("migrate_lateness", migrateLateness)
			run("rolling_schedule", rollingSchedule)
			run("stale_calendar", staleCalendar)
			run("failure_policy", retries)
			run("transaction", transactional)
			run("enqueue_replay", enqueueReplay)
			run("enqueue_race", enqueueRace)
			run("replay_during_execution", replayDuringExecution)
			run("wakeup", wakeup)
			if b.driver == "pgx" {
				run("notify", notify)
				run("fallback", fallback)
				run("silent_probe", silentProbe)
			}
			run("burst", burst)
			run("table_prefix", tablePrefix)
			run("database_clock", databaseClock)
			run("downtime_and_overlap", downtime)
			run("shutdown_success", shutdownSuccess)
			run("graceful_shutdown", gracefulShutdown)
			run("standalone_drain", standaloneDrain)
			run("timeout", timeout)
			run("shutdown_and_restart", shutdown)
			run("stale_owner", func(t *testing.T, f fixture) { staleOwner(t, f, false) })
			run("stale_owner_shutdown", func(t *testing.T, f fixture) { staleOwner(t, f, true) })
			run("crash_and_recover", func(t *testing.T, f fixture) { crash(t, f, 2) })
			run("crash_on_last_attempt", func(t *testing.T, f fixture) { crash(t, f, 1) })
		})
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

const lease = 900 * time.Millisecond

func (f fixture) node(t *testing.T, id string, job tl.Job) *tl.Scheduler {
	t.Helper()
	s, err := tl.New(f.source(f.db), tl.Config{
		WorkerID: id, PollInterval: 25 * time.Millisecond, Concurrency: 2, Lease: lease,
	})
	check(t, err)
	check(t, s.Register(job))
	return s
}

// Stop and join workers before the next subtest shares the same database.
func start(t *testing.T, s *tl.Scheduler) func() {
	t.Helper()
	startup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	err := s.Start(startup)
	cancel()
	check(t, err)
	stop := sync.OnceFunc(func() {
		drain, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		check(t, s.Shutdown(drain))
	})
	t.Cleanup(stop)
	return stop
}

func eventually(t *testing.T, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(12 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("timed out waiting for durable state")
}

func finished(t *testing.T, s *tl.Scheduler, id, status string, attempts ...string) {
	t.Helper()
	var run tl.Run
	eventually(t, func() bool {
		var err error
		run, err = s.GetRun(t.Context(), id)
		check(t, err)
		return run.Status == "succeeded" || run.Status == "failed"
	})
	if run.Status != status || run.Attempt != len(attempts) || (status == "failed" && run.LastError == "") {
		t.Fatalf("want %s after %d attempts, got %+v", status, len(attempts), run)
	}
	history, err := s.Attempts(t.Context(), id)
	check(t, err)
	if len(history) != len(attempts) {
		t.Fatalf("expected %v, got %+v", attempts, history)
	}
	for i, a := range history {
		if a.Number != i+1 || a.Status != attempts[i] || a.WorkerID == "" || (a.Status == "failed" && a.Error == "") {
			t.Fatalf("expected %v, got %+v", attempts, history)
		}
	}
}

func (f fixture) now(t *testing.T) time.Time {
	t.Helper()
	s, err := tl.New(f.source(f.db), tl.Config{})
	check(t, err)
	now, err := s.Now(t.Context())
	check(t, err)
	return now
}

func contention(t *testing.T, f fixture) {
	at := f.now(t).Add(250 * time.Millisecond)
	var calls atomic.Int32
	job := tl.Job{Name: f.name, MaxAttempts: 3, Handler: func(ctx context.Context, task tl.Task) error {
		calls.Add(1)
		if task.Name != f.name || string(task.Payload) != "hello" || !task.ScheduledAt.Equal(at) {
			return errors.New("unexpected task")
		}
		// Cross two full leases with other workers polling for takeovers.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * lease):
			return nil
		}
	}}
	const count = 5
	var nodes [count]*tl.Scheduler
	var ids [count]string
	var errs [count]error
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	for i := range count {
		nodes[i] = f.node(t, fmt.Sprintf("node-%d", i), job)
		start(t, nodes[i])
		wg.Go(func() {
			<-barrier
			ids[i], errs[i] = nodes[i].Enqueue(t.Context(), tl.Request{Job: f.name, Key: "idem", At: at, Payload: []byte("hello")})
		})
	}
	close(barrier)
	wg.Wait()
	for i := range count {
		check(t, errs[i])
		if ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("different run IDs for one key: %q", ids)
		}
	}
	finished(t, nodes[0], ids[0], "succeeded", "succeeded")
	history, err := nodes[0].Attempts(t.Context(), ids[0])
	check(t, err)
	if history[0].StartedAt.Before(at) {
		t.Fatalf("premature claim: %v < %v", history[0].StartedAt, at)
	}
	id, err := nodes[0].Enqueue(t.Context(), tl.Request{Job: f.name, Key: "idem", At: at, Payload: []byte("hello")})
	check(t, err)
	if _, err := nodes[0].Enqueue(t.Context(), tl.Request{Job: f.name, Key: "idem", At: at, Payload: []byte("different")}); !errors.Is(err, tl.ErrConflict) {
		t.Fatalf("changed payload with same key: %v", err)
	}
	if _, err := nodes[0].Enqueue(t.Context(), tl.Request{Job: f.name, Key: "idem", At: at.Add(time.Millisecond), Payload: []byte("hello")}); !errors.Is(err, tl.ErrConflict) {
		t.Fatalf("changed schedule with same key: %v", err)
	}
	runs, err := nodes[0].Runs(t.Context(), f.name, 10)
	check(t, err)
	if id != ids[0] || len(runs) != 1 || calls.Load() != 1 {
		t.Fatalf("duplicate execution: runs=%+v calls=%d", runs, calls.Load())
	}
}

func cron(t *testing.T, f fixture) {
	var mu sync.Mutex
	calls := map[int64]int{}
	job := tl.Job{Name: f.name, Cron: "@every 1s", MaxAttempts: 2, Handler: func(ctx context.Context, task tl.Task) error {
		mu.Lock()
		calls[task.ScheduledAt.UnixMilli()]++
		mu.Unlock()
		return nil
	}}
	var s *tl.Scheduler
	for i := range 3 {
		s = f.node(t, fmt.Sprintf("node-%d", i), job)
		start(t, s)
	}
	eventually(t, func() bool {
		runs, err := s.Runs(t.Context(), f.name, 10)
		check(t, err)
		mu.Lock()
		defer mu.Unlock()
		seen := map[int64]bool{}
		for _, run := range runs {
			if run.Status != "succeeded" {
				continue
			}
			at := run.ScheduledAt.UnixMilli()
			if seen[at] || calls[at] != 1 {
				t.Fatalf("tick %d: runs=%+v calls=%v", at, runs, calls)
			}
			seen[at] = true
		}
		return len(seen) >= 2
	})
}

func retries(t *testing.T, f fixture) {
	// Only the producer has the original retry budget, interval and timeout.
	// A rolling upgrade must not silently change any of them on existing runs.
	job := tl.Job{Name: f.name, MaxAttempts: 3, RetryDelay: 100 * time.Millisecond, Timeout: 3 * time.Second, Handler: func(ctx context.Context, task tl.Task) error {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 3*time.Second {
			return tl.Permanent(errors.New("lost stored timeout"))
		}
		switch string(task.Payload) {
		case "permanent":
			return tl.Permanent(errors.New("bad input"))
		case "recover":
			if task.Attempt == 1 {
				panic("temporary panic")
			}
			if task.Attempt == 3 {
				return nil
			}
		}
		return errors.New("transient failure")
	}}
	producer := f.node(t, "producer", job)
	job.MaxAttempts, job.RetryDelay, job.Timeout = 1, time.Minute, time.Minute
	start(t, f.node(t, "first", job))
	start(t, f.node(t, "second", job))
	for _, tc := range []struct {
		key, status string
		attempts    []string
	}{
		{"permanent", "failed", []string{"failed"}},
		{"recover", "succeeded", []string{"failed", "failed", "succeeded"}},
		{"exhaust", "failed", []string{"failed", "failed", "failed"}},
	} {
		id, err := producer.Enqueue(t.Context(), tl.Request{Job: f.name, Key: tc.key, Payload: []byte(tc.key)})
		check(t, err)
		finished(t, producer, id, tc.status, tc.attempts...)
	}
}

// A subprocess exits in the handler without running any deferred cleanup.
const crashExit = 73

func TestCrashChild(t *testing.T) {
	name := os.Getenv("TICKLEASE_CRASH_JOB")
	if name == "" {
		t.Skip("subprocess only")
	}
	for _, b := range databases {
		if b.driver != os.Getenv("TICKLEASE_CRASH_DRIVER") {
			continue
		}
		db, err := sql.Open(b.driver, os.Getenv(b.env))
		check(t, err)
		defer db.Close()
		f := fixture{b, db, name}
		s := f.node(t, "crashed", tl.Job{Name: name, MaxAttempts: 2, Handler: func(context.Context, tl.Task) error {
			os.Exit(crashExit)
			return nil
		}})
		check(t, s.Run(t.Context()))
	}
	t.Fatal("child never reached the handler")
}

func crash(t *testing.T, f fixture, maxAttempts int) {
	var calls atomic.Int32
	job := tl.Job{Name: f.name, MaxAttempts: maxAttempts, Handler: func(ctx context.Context, task tl.Task) error {
		calls.Add(1)
		return nil
	}}
	survivor := f.node(t, "survivor", job)
	id, err := survivor.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "crash"})
	check(t, err)
	exe, err := os.Executable()
	check(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestCrashChild$")
	cmd.Env = append(os.Environ(), "TICKLEASE_CRASH_JOB="+f.name, "TICKLEASE_CRASH_DRIVER="+f.driver)
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != crashExit {
		t.Fatalf("child: %v\n%s", err, out)
	}
	run, err := survivor.GetRun(t.Context(), id)
	check(t, err)
	if run.Status != "running" || run.Attempt != 1 || run.MaxAttempts != maxAttempts {
		t.Fatalf("crash did not leave the expected durable claim: %+v", run)
	}
	start(t, survivor)
	if maxAttempts == 1 {
		finished(t, survivor, id, "failed", "expired")
	} else {
		finished(t, survivor, id, "succeeded", "expired", "succeeded")
	}
	if got := int(calls.Load()); got != maxAttempts-1 {
		t.Fatalf("survivor executed %d times after one crashed claim, budget is %d", got, maxAttempts)
	}
}

func shutdown(t *testing.T, f fixture) {
	entered := make(chan struct{}, 1)
	job := tl.Job{Name: f.name, MaxAttempts: 2, RetryDelay: 50 * time.Millisecond, Handler: func(ctx context.Context, task tl.Task) error {
		if task.Attempt == 1 {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	first := f.node(t, "first", job)
	id, err := first.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "shutdown"})
	check(t, err)
	stop := start(t, first)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	interrupt(t, first)
	stop()
	second := f.node(t, "second", job)
	start(t, second)
	finished(t, second, id, "succeeded", "failed", "succeeded")
}

// A blocked heartbeat abandons its claim locally. Shutdown stops renewal too,
// but the old worker still tries to persist its result using a fresh context.
// Both nodes reuse the same WorkerID so only the attempt number fences that write.
func staleOwner(t *testing.T, f fixture, shutdown bool) {
	isolated, err := sql.Open(f.driver, os.Getenv(f.env))
	check(t, err)
	isolated.SetMaxOpenConns(1)
	t.Cleanup(func() { isolated.Close() })
	var logs strings.Builder
	first, err := tl.New(f.source(isolated), tl.Config{
		WorkerID: "same-owner", Lease: lease, PollInterval: 25 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	check(t, err)
	ready := make(chan error, 1)
	cancelled := make(chan error, 1)
	release := make(chan struct{})
	takeover := make(chan struct{}, 1)
	finish := make(chan struct{})
	job := tl.Job{Name: f.name, MaxAttempts: 2, RetryDelay: 50 * time.Millisecond, Handler: func(ctx context.Context, task tl.Task) error {
		if task.Attempt == 2 {
			takeover <- struct{}{}
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		conn, err := isolated.Conn(ctx)
		ready <- err
		if err != nil {
			return err
		}
		defer conn.Close()
		<-ctx.Done()
		cancelled <- context.Cause(ctx)
		<-release // Deliberately keep running until the successor owns the run.
		return tl.Permanent(errors.New("stale result"))
	}}
	check(t, first.Register(job))
	id, err := first.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "stale"})
	check(t, err)
	stop := start(t, first)
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	select {
	case err := <-ready:
		check(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("first worker did not acquire connection")
	}
	if shutdown {
		interrupt(t, first)
	}
	select {
	case cause := <-cancelled:
		if shutdown != errors.Is(cause, context.Canceled) {
			t.Fatalf("unexpected cancellation cause: %v", cause)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("first handler was not cancelled")
	}
	second := f.node(t, "same-owner", job)
	start(t, second)
	select {
	case <-takeover:
	case <-time.After(6 * time.Second):
		t.Fatal("survivor did not reclaim expired work")
	}
	unblock()
	stop()
	if t.Failed() {
		return // A timed-out worker may still be writing logs.
	}
	if shutdown && !strings.Contains(logs.String(), "ticklease: stale claim") {
		t.Fatalf("expected the stale write to be rejected, got logs: %s", logs.String())
	}
	run, err := second.GetRun(t.Context(), id)
	check(t, err)
	if run.Status != "running" || run.Attempt != 2 || run.WorkerID != "same-owner" {
		t.Fatalf("stale result overwrote successor: %+v", run)
	}
	close(finish)
	finished(t, second, id, "succeeded", "expired", "succeeded")
}

func timeout(t *testing.T, f fixture) {
	job := tl.Job{Name: f.name, MaxAttempts: 2, Timeout: 100 * time.Millisecond, RetryDelay: 25 * time.Millisecond, Handler: func(ctx context.Context, task tl.Task) error {
		if task.Attempt == 1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(3 * time.Second):
				return tl.Permanent(errors.New("no deadline"))
			}
		}
		return nil
	}}
	s := f.node(t, "timeout", job)
	id, err := s.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "timeout"})
	check(t, err)
	start(t, s)
	finished(t, s, id, "succeeded", "failed", "succeeded")
}
