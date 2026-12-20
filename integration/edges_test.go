package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

func blockedCandidate(t *testing.T, f fixture) {
	ctx := t.Context()
	seen := make(chan string, 2)
	s := f.node(t, "worker", tl.Job{Name: f.name, MaxAttempts: 1, Handler: func(_ context.Context, task tl.Task) error {
		seen <- task.RunID
		return nil
	}})
	first, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "first", At: f.now(t).Add(-time.Minute)})
	check(t, err)
	second, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "second"})
	check(t, err)

	// Hold a write lock on the oldest candidate across several polls.
	tx, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	query := "UPDATE tl_runs SET worker_id='held' WHERE id=?"
	if f.dialect == tl.Postgres {
		query = "UPDATE tl_runs SET worker_id='held' WHERE id=$1"
	}
	_, err = tx.ExecContext(ctx, query, first)
	check(t, err)
	start(t, s)
	select {
	case id := <-seen:
		if id != second {
			t.Fatalf("expected unlocked run %s first, got %s", second, id)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("locked candidate blocked unrelated work")
	}
	finished(t, s, second, "succeeded", "succeeded")
	check(t, tx.Rollback())
	finished(t, s, first, "succeeded", "succeeded")
}

func incompleteSchema(t *testing.T, f fixture) {
	// Shadow the real table on a single disposable connection.
	db, err := sql.Open(f.driver, os.Getenv(f.env))
	check(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	f.db = db
	_, err = db.ExecContext(t.Context(), "CREATE TEMPORARY TABLE tl_runs (id VARCHAR(64) PRIMARY KEY)")
	check(t, err)
	s := f.node(t, "worker", tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := s.Run(ctx); err == nil || !strings.Contains(err.Error(), "Migrate") {
		t.Fatalf("expected migration guidance for a one-shot worker, got %v", err)
	}
}

func transactional(t *testing.T, f fixture) {
	ctx := t.Context()
	var count atomic.Int32
	job := tl.Job{Name: f.name, Handler: func(_ context.Context, task tl.Task) error {
		count.Add(1)
		if string(task.Payload) != "hello" {
			return errors.New("bad payload")
		}
		return nil
	}}
	s := f.node(t, "writer", job)
	tx, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	id, err := s.EnqueueTx(ctx, tx, tl.Request{Job: f.name, Key: "key", Payload: []byte("hello")})
	check(t, err)
	if _, err := s.GetRun(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("uncommitted run visible", err)
	}
	check(t, tx.Rollback())
	if _, err := s.GetRun(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("rollback left a run", err)
	}
	start(t, s)
	tx2, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx2.Rollback()
	id2, err := s.EnqueueTx(ctx, tx2, tl.Request{Job: f.name, Key: "key", Payload: []byte("hello")})
	check(t, err)
	time.Sleep(2 * 25 * time.Millisecond)
	if count.Load() != 0 {
		t.Fatal("handler ran before commit")
	}
	check(t, tx2.Commit())
	if id2 != id {
		t.Fatal("key changed across rollback")
	}
	if _, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "key", Payload: []byte("different")}); !errors.Is(err, tl.ErrConflict) {
		t.Fatalf("want conflict: %v", err)
	}
	finished(t, s, id, "succeeded", "succeeded")
	if count.Load() != 1 {
		t.Fatal("wrong invocation count")
	}
}

func downtime(t *testing.T, f fixture) {
	ctx := t.Context()
	seen := make(chan tl.Task, 2)
	block := make(chan struct{})
	job := tl.Job{Name: f.name, Cron: "@every 1h", Handler: func(ctx context.Context, j tl.Task) error {
		select {
		case seen <- j:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-block:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	first := f.node(t, "init", job)
	stop := start(t, first)
	query := "SELECT next_ms FROM tl_schedules WHERE name=?"
	update := "UPDATE tl_schedules SET next_ms=? WHERE name=?"
	if f.dialect == tl.Postgres {
		query = "SELECT next_ms FROM tl_schedules WHERE name=$1"
		update = "UPDATE tl_schedules SET next_ms=$1 WHERE name=$2"
	}
	var next int64
	eventually(t, func() bool { return f.db.QueryRowContext(ctx, query, f.name).Scan(&next) == nil })
	stop()
	conflict := job
	conflict.Cron = "@every 2h"
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := f.node(t, "conflict", conflict).Run(short); !errors.Is(err, tl.ErrScheduleConflict) {
		t.Fatalf("expected conflict, got %v", err)
	}
	// An outage spanning four instants. The next deadline remains on phase.
	old := f.now(t).Truncate(time.Second).Add(-3*time.Hour - 10*time.Minute)
	_, err := f.db.ExecContext(ctx, update, old.UnixMilli(), f.name)
	check(t, err)
	s := f.node(t, "a", job)
	start(t, s)
	start(t, f.node(t, "b", job))
	var task tl.Task
	select {
	case task = <-seen:
	case <-time.After(4 * time.Second):
		t.Fatal("did not catch up")
	}
	if !task.ScheduledAt.Equal(old) {
		t.Fatalf("got %v, want %v", task.ScheduledAt, old)
	}
	check(t, f.db.QueryRowContext(ctx, query, f.name).Scan(&next))
	if next != old.Add(4*time.Hour).UnixMilli() {
		t.Fatal("misfire drift")
	}
	// Force another occurrence due while this one is still running.
	_, err = f.db.ExecContext(ctx, update, f.now(t).Add(-time.Second).UnixMilli(), f.name)
	check(t, err)
	select {
	case <-seen:
		t.Fatal("overlap")
	case <-time.After(250 * time.Millisecond):
	}
	runs, err := s.Runs(ctx, f.name, 20)
	check(t, err)
	if len(runs) != 1 {
		t.Fatal("extra occurrences", runs)
	}
	close(block)
	finished(t, s, task.RunID, "succeeded", "succeeded")
	select {
	case second := <-seen:
		finished(t, s, second.RunID, "succeeded", "succeeded")
	case <-time.After(4 * time.Second):
		t.Fatal("schedule stuck after completion")
	}
}

func shutdownSuccess(t *testing.T, f fixture) {
	entered := make(chan struct{})
	s := f.node(t, "stopping", tl.Job{Name: f.name, MaxAttempts: 1, Handler: func(ctx context.Context, task tl.Task) error {
		close(entered)
		<-ctx.Done()
		return nil // already committed a business effect
	}})
	id, err := s.Enqueue(t.Context(), tl.Request{Job: f.name, Key: "committed"})
	check(t, err)
	stop := start(t, s)
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("not started")
	}
	interrupt(t, s)
	stop()
	finished(t, s, id, "succeeded", "succeeded")
}

func interrupt(t *testing.T, s *tl.Scheduler) {
	t.Helper()
	drain, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(drain); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline, got %v", err)
	}
}

func gracefulShutdown(t *testing.T, f fixture) {
	ctx := t.Context()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	job := tl.Job{Name: f.name, MaxAttempts: 1, Handler: func(ctx context.Context, task tl.Task) error {
		if calls.Add(1) == 1 {
			close(entered)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}}
	s := f.node(t, "draining", job)
	id, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "first"})
	check(t, err)
	start(t, s)
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("task did not start")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.Shutdown(ctx) }()
	other := f.node(t, "other", job)
	start(t, other)
	select {
	case err := <-stopped:
		t.Fatalf("did not wait for handler: %v", err)
	case <-time.After(2 * lease):
	}
	next, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "second"})
	check(t, err)
	close(release)
	check(t, <-stopped)
	finished(t, s, id, "succeeded", "succeeded")
	finished(t, other, next, "succeeded", "succeeded")
	r, err := s.GetRun(ctx, next)
	check(t, err)
	if calls.Load() != 2 || r.WorkerID != "other" {
		t.Fatalf("unexpected claims: %d %+v", calls.Load(), r)
	}
}

// A signal to a standalone worker must not cancel an in-flight handler.
func standaloneDrain(t *testing.T, f fixture) {
	ctx, signal := context.WithCancel(t.Context())
	defer signal()
	started := make(chan struct{})
	release := make(chan struct{})
	s := f.node(t, "standalone", tl.Job{Name: f.name, MaxAttempts: 1, Handler: func(ctx context.Context, _ tl.Task) error {
		close(started)
		select {
		case <-release:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	id, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "worker"})
	check(t, err)
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	select {
	case <-started:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(4 * time.Second):
		t.Fatal("worker did not start")
	}
	signal()
	select {
	case err := <-done:
		t.Fatalf("did not drain: %v", err)
	case <-time.After(75 * time.Millisecond):
	}
	close(release)
	check(t, <-done)
	finished(t, s, id, "succeeded", "succeeded")
}
