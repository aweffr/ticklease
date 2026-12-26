package integration_test

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

// A non-UTC session and a long-lived transaction must still observe the
// statement's actual instant. One open connection also detects pool re-entry.
func databaseClock(t *testing.T, f fixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	pool, err := sql.Open(f.driver, os.Getenv(f.env))
	check(t, err)
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	zone := "SET time_zone = '+05:45'"
	reference := "SELECT FLOOR(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000)"
	if f.dialect == "postgres" {
		zone = "SET TIME ZONE 'Asia/Kathmandu'"
		reference = "SELECT CAST(FLOOR(EXTRACT(EPOCH FROM clock_timestamp())*1000) AS BIGINT)"
	}
	_, err = pool.ExecContext(ctx, zone)
	check(t, err)
	read := func() time.Time {
		var ms int64
		check(t, f.db.QueryRowContext(ctx, reference).Scan(&ms))
		return time.UnixMilli(ms).UTC()
	}
	s, err := tl.New(f.source(pool), tl.Config{})
	check(t, err)
	check(t, s.Register(tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error { return nil }}))
	before := read()
	now, err := s.Now(ctx)
	check(t, err)
	if now.Location() != time.UTC || now.Before(before) || now.After(read()) {
		t.Fatalf("database clock changed with session time zone: %v", now)
	}

	tx, err := pool.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	time.Sleep(40 * time.Millisecond)
	before = read()
	id, err := s.EnqueueTx(ctx, tl.SQLTx(tx), tl.Request{Job: f.name, Key: "inside"})
	check(t, err)
	after := read()
	check(t, tx.Commit())
	run, err := s.GetRun(ctx, id)
	check(t, err)
	if run.ScheduledAt.Before(before) || run.ScheduledAt.After(after) || !run.AvailableAt.Equal(run.ScheduledAt) {
		t.Fatalf("expected enqueue statement time in [%s, %s], got %+v", before, after, run)
	}
	stop := start(t, s)
	defer stop()
	finished(t, s, id, tl.StatusSucceeded, tl.StatusSucceeded)
	attempts, err := s.Attempts(ctx, id)
	check(t, err)
	a := attempts[0]
	if a.StartedAt.Before(after) || a.FinishedAt.Before(a.StartedAt) || a.FinishedAt.After(read()) {
		t.Fatalf("attempt timestamps outside database clock bounds: %+v", a)
	}
}
