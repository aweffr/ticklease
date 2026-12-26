package integration_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
	"github.com/aweffr/ticklease/drivers/postgres"
	"github.com/aweffr/ticklease/internal/driver"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Use a private channel so the counter also detects erroneous notifications.
func notify(t *testing.T, f fixture) {
	ctx := t.Context()
	poolConfig, err := pgxpool.ParseConfig(os.Getenv(f.env))
	check(t, err)
	poolConfig.MaxConns = 1
	prefix := "notify_" + strings.ToLower(rand.Text())
	poolConfig.ConnConfig.RuntimeParams["application_name"] = prefix
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	check(t, err)
	t.Cleanup(pool.Close)
	source := postgres.New(pool)
	t.Cleanup(func() { check(t, source.Close()) })
	cfg := tl.Config{TablePrefix: prefix, PollInterval: time.Hour}
	entered := make(chan tl.Task, 10)
	job := tl.Job{Name: f.name, Handler: func(_ context.Context, task tl.Task) error { entered <- task; return nil }}
	node := func(source tl.Database, cfg tl.Config) *tl.Scheduler {
		s, err := tl.New(source, cfg)
		check(t, err)
		check(t, s.Register(job))
		return s
	}
	worker := node(source, cfg)
	check(t, worker.Migrate(ctx))
	t.Cleanup(func() {
		_, err := f.db.Exec(fmt.Sprintf("DROP TABLE %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", prefix))
		check(t, err)
	})
	producer := node(f.source(f.db), cfg)
	stop := start(t, worker)
	healthy := func() bool { return worker.Stats().NotifyState == tl.NotifyHealthy }
	eventually(t, healthy)
	// Exercise a real database/sql producer and the native single-connection pool.
	await := func(id string) {
		select {
		case got := <-entered:
			if got.RunID != id {
				t.Fatalf("unexpected task %s", got.RunID)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("missed wake, stats=%+v", worker.Stats())
		}
		finished(t, worker, id, "succeeded", "succeeded")
	}
	req := tl.Request{Job: f.name, Key: "first"}
	id, err := producer.Enqueue(ctx, req)
	check(t, err)
	await(id)
	eventually(t, func() bool { return worker.Stats().Notifications == 1 })
	_, err = producer.Enqueue(ctx, req)
	check(t, err)
	disabled := cfg
	disabled.DisableNotify = true
	silent := node(postgres.NewSQL(f.db), disabled)
	if silent.Stats().NotifyState != tl.NotifyDisabled {
		t.Fatal("notifications enabled")
	}
	_, err = silent.Enqueue(ctx, tl.Request{Job: f.name, Key: "silent", At: f.now(t).Add(time.Hour)})
	check(t, err)

	req.Key = "native"
	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(ctx)
		check(t, err)
		defer tx.Rollback(ctx)
		id, err = producer.EnqueueTx(ctx, postgres.Tx(tx), req)
		check(t, err)
		_, err = producer.EnqueueTx(ctx, postgres.Tx(tx), req)
		check(t, err)
		// No claim, completion, replay, disabled write or uncommitted write
		// may emit another signal.
		time.Sleep(75 * time.Millisecond)
		if n := worker.Stats().Notifications; n != 1 {
			t.Fatalf("unexpected notifications: %d", n)
		}
		if !commit {
			check(t, tx.Rollback(ctx))
			continue
		}
		check(t, tx.Commit(ctx))
	}
	await(id)
	eventually(t, func() bool { return worker.Stats().Notifications == 2 })
	at := f.now(t).Add(300 * time.Millisecond)
	id, err = producer.Enqueue(ctx, tl.Request{Job: f.name, Key: "delayed", At: at})
	check(t, err)
	await(id)
	attempts, err := producer.Attempts(ctx, id)
	check(t, err)
	if attempts[0].StartedAt.UnixMilli() < at.UnixMilli() {
		t.Fatal("early claim")
	}

	// Terminate only this test's listener. A new session must verify and
	// pick up an unnotified write before the one-hour poll.
	var killed bool
	check(t, f.db.QueryRowContext(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity
 WHERE application_name=$1 AND query LIKE 'LISTEN %' AND state='idle'`, prefix).Scan(&killed))
	if !killed {
		t.Fatal("listener still connected")
	}
	eventually(t, func() bool { return !healthy() && !worker.Stats().DegradedSince.IsZero() })
	id, err = silent.Enqueue(ctx, tl.Request{Job: f.name, Key: "missed"})
	check(t, err)
	await(id)
	eventually(t, func() bool { return healthy() && worker.Stats().ReconnectAttempts > 0 })
	stop()
	eventually(t, func() bool {
		var count int
		check(t, f.db.QueryRowContext(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND query LIKE 'LISTEN %'", prefix).Scan(&count))
		return count == 0
	})
	check(t, source.Close())
	check(t, pool.Ping(ctx))
}

func fallback(t *testing.T, f fixture) {
	cfg := tl.Config{PollInterval: 25 * time.Millisecond}
	s, err := tl.New(postgres.NewSQL(f.db, postgres.WithListenerDSN("host=/nonexistent/ticklease dbname=postgres")), cfg)
	check(t, err)
	job := tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }}
	check(t, s.Register(job))
	start(t, s)
	eventually(t, func() bool { return !s.Stats().DegradedSince.IsZero() })
	cfg.DisableNotify = true
	p, err := tl.New(postgres.NewSQL(f.db), cfg)
	check(t, err)
	check(t, p.Register(job))
	id, err := p.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "fallback", At: f.now(t).Add(150 * time.Millisecond)})
	check(t, err)
	finished(t, p, id, "succeeded", "succeeded")
	if s.Stats().NotifyState != tl.NotifyDegraded {
		t.Fatal("expected polling")
	}
}

// Drop only the probe subscription while keeping the physical connection
// alive. A socket ping alone would incorrectly report this session healthy.
func silentProbe(t *testing.T, f fixture) {
	source := f.source(f.db)
	connect := source.Listen
	source.Listen = func(ctx context.Context, ready, probe string) (driver.Listener, error) {
		return connect(ctx, ready, probe+"_other")
	}
	var logs strings.Builder
	cfg := tl.Config{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	s, err := tl.New(source, cfg)
	check(t, err)
	check(t, s.Register(tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }}))
	stop := start(t, s)
	eventually(t, func() bool { return !s.Stats().DegradedSince.IsZero() })
	stop()
	if !strings.Contains(logs.String(), "reason=probe_receive") || s.Stats().NotifyState != tl.NotifyDegraded {
		t.Fatal(logs.String())
	}
}

func TestPgBouncer(t *testing.T) {
	dsn := os.Getenv("PGBOUNCER_DSN")
	if dsn == "" {
		t.Skip("set PGBOUNCER_DSN to transaction pooling endpoint")
	}
	db, err := sql.Open("pgx", dsn)
	check(t, err)
	defer db.Close()
	source := postgres.NewSQL(db, postgres.WithListenerDSN(os.Getenv("POSTGRES_DSN")))
	cfg := tl.Config{PollInterval: time.Hour}
	s, err := tl.New(source, cfg)
	check(t, err)
	p, err := tl.New(source, cfg)
	check(t, err)
	job := tl.Job{Name: "bouncer-" + strings.ToLower(rand.Text()), Handler: func(context.Context, tl.Task) error { return nil }}
	check(t, s.Migrate(t.Context()))
	check(t, s.Register(job))
	check(t, p.Register(job))
	defer start(t, s)()
	eventually(t, func() bool { return s.Stats().NotifyState == tl.NotifyHealthy })
	id, err := p.Enqueue(t.Context(), tl.Request{Job: job.Name, Key: "bouncer"})
	check(t, err)
	finished(t, p, id, "succeeded", "succeeded")
	eventually(t, func() bool { return s.Stats().Notifications > 0 })
}

// Check the real production intervals together, without a test-only clock.
// This producer intentionally suppresses all notifications.
func TestPostgresSafetyScan(t *testing.T) {
	if os.Getenv("TICKLEASE_LONG_TESTS") != "1" {
		t.Skip("set TICKLEASE_LONG_TESTS=1 for real 30s/60s timers")
	}
	dsn := os.Getenv("POSTGRES_DSN")
	db, err := sql.Open("pgx", dsn)
	check(t, err)
	defer db.Close()
	cfg := tl.Config{PollInterval: time.Hour, TablePrefix: "safety_" + strings.ToLower(rand.Text())}
	source := postgres.NewSQL(db, postgres.WithListenerDSN(dsn))
	s, err := tl.New(source, cfg)
	check(t, err)
	cfg.DisableNotify = true
	p, err := tl.New(source, cfg)
	check(t, err)
	check(t, s.Migrate(t.Context()))
	defer db.Exec(fmt.Sprintf("DROP TABLE %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", cfg.TablePrefix))
	seen := make(chan time.Time, 1)
	job := tl.Job{Name: "check", Handler: func(context.Context, tl.Task) error { seen <- time.Now(); return nil }}
	check(t, s.Register(job))
	check(t, p.Register(job))
	before := time.Now()
	defer start(t, s)()
	eventually(t, func() bool { return s.Stats().NotifyState == tl.NotifyHealthy })
	first := s.Stats().LastVerifiedAt
	time.Sleep(500 * time.Millisecond)
	_, err = p.Enqueue(t.Context(), tl.Request{Job: job.Name, Key: "lost"})
	check(t, err)
	select {
	case at := <-seen:
		t.Log("silent write found", at.Sub(before))
		if at.Sub(before) < 29*time.Second {
			t.Fatal("unexpected early scan")
		}
	case <-time.After(33 * time.Second):
		t.Fatal("missed safety scan")
	}
	time.Sleep(time.Until(before.Add(time.Minute)))
	eventually(t, func() bool { return s.Stats().LastVerifiedAt.After(first) })
	stats := s.Stats()
	t.Log("verification interval", stats.LastVerifiedAt.Sub(first))
	if stats.ReconnectAttempts != 0 || stats.Notifications != 0 {
		t.Fatal(stats)
	}
}
