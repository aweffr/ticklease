package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

func enqueueReplay(t *testing.T, f fixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s := f.node(t, "replay", tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }})
	req := tl.Request{Job: f.name, Key: "key", At: f.now(t).Add(time.Hour), Payload: []byte("same")}
	if _, err := s.EnqueueTx(ctx, nil, req); err == nil {
		t.Fatal("accepted nil transaction")
	}
	tx, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	id, err := s.EnqueueTx(ctx, tl.SQLTx(tx), req)
	check(t, err)
	again, err := s.EnqueueTx(ctx, tl.SQLTx(tx), req)
	check(t, err)
	if again != id {
		t.Fatal("changed ID")
	}
	conflict := req
	conflict.Payload = []byte("changed")
	if _, err = s.EnqueueTx(ctx, tl.SQLTx(tx), conflict); !errors.Is(err, tl.ErrConflict) {
		t.Fatal(err)
	}
	conflict = req
	conflict.At = req.At.Add(time.Millisecond)
	if _, err = s.EnqueueTx(ctx, tl.SQLTx(tx), conflict); !errors.Is(err, tl.ErrConflict) {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(ctx, "UPDATE tl_runs SET worker_id='ok' WHERE 1=0")
	check(t, err)
	check(t, tx.Commit())
	req.At = time.Time{}
	again, err = s.Enqueue(ctx, req)
	check(t, err)
	r, err := s.GetRun(ctx, id)
	check(t, err)
	if again != id || r.ScheduledAt != conflict.At.Add(-time.Millisecond) {
		t.Fatalf("replay rescheduled: %+v", r)
	}

	// Establish a snapshot before another producer commits. MySQL must use
	// a current read, PostgreSQL surfaces a serialization failure to the caller.
	tx, err = f.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	check(t, err)
	defer tx.Rollback()
	var count int
	check(t, tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM tl_runs").Scan(&count))
	req.Key = "snapshot"
	id, err = s.Enqueue(ctx, req)
	check(t, err)
	again, err = s.EnqueueTx(ctx, tl.SQLTx(tx), req)
	if f.dialect == "postgres" {
		var state interface{ SQLState() string }
		if !errors.As(err, &state) || state.SQLState() != "40001" {
			t.Fatalf("expected serialization failure: %v", err)
		}
	} else {
		check(t, err)
		if again != id {
			t.Fatal("missed concurrent insert")
		}
	}
}

func enqueueRace(t *testing.T, f fixture) {
	s := f.node(t, "race", tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }})
	for _, commit := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		req := tl.Request{Job: f.name, Key: "commit"}
		if !commit {
			req.Key = "rollback"
		}
		a, err := f.db.BeginTx(ctx, nil)
		check(t, err)
		defer a.Rollback()
		id, err := s.EnqueueTx(ctx, tl.SQLTx(a), req)
		check(t, err)
		b, err := f.db.BeginTx(ctx, nil)
		check(t, err)
		defer b.Rollback()
		done := make(chan error, 1)
		var other string
		go func() { var err error; other, err = s.EnqueueTx(ctx, tl.SQLTx(b), req); done <- err }()
		select {
		case err := <-done:
			t.Fatalf("did not wait for first transaction: %v", err)
		case <-time.After(30 * time.Millisecond):
		}
		if commit {
			check(t, a.Commit())
		} else {
			check(t, a.Rollback())
		}
		check(t, <-done)
		check(t, b.Commit())
		if other != id {
			t.Fatal("different IDs")
		}
		_, err = s.GetRun(ctx, id)
		check(t, err)
	}
}

// A retry of an already visible request must not hold the worker's row lock
// while the caller finishes other business writes.
func replayDuringExecution(t *testing.T, f fixture) {
	ctx := t.Context()
	entered := make(chan struct{})
	release := make(chan struct{})
	s := f.node(t, "active", tl.Job{Name: f.name, MaxAttempts: 1, Handler: func(ctx context.Context, _ tl.Task) error {
		close(entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	}})
	req := tl.Request{Job: f.name, Key: "active"}
	id, err := s.Enqueue(ctx, req)
	check(t, err)
	start(t, s)
	select {
	case <-entered:
	case <-time.After(4 * time.Second):
		t.Fatal("handler did not start")
	}
	tx, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	again, err := s.EnqueueTx(ctx, tl.SQLTx(tx), req)
	check(t, err)
	if again != id {
		t.Fatal("replay returned another ID")
	}
	time.Sleep(lease + lease/3)
	close(release)
	// Read from another connection before committing the replay.
	eventually(t, func() bool {
		r, err := s.GetRun(ctx, id)
		check(t, err)
		if r.Status == tl.StatusFailed || r.AvailableAt.Before(f.now(t)) && r.Status == tl.StatusRunning {
			t.Fatal("replay blocked the worker", r)
		}
		return r.Status == tl.StatusSucceeded
	})
	check(t, tx.Commit())
}
