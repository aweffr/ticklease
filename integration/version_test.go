package integration_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

type schedule struct {
	version, next      int64
	spec, zone, active string
}

func (f fixture) schedule(t *testing.T) schedule {
	t.Helper()
	var r schedule
	q := "SELECT schedule_version,next_ms,spec,zone_name,active_run FROM tl_schedules WHERE name=?"
	if f.dialect == "postgres" {
		q = strings.Replace(q, "?", "$1", 1)
	}
	check(t, f.db.QueryRowContext(t.Context(), q, f.name).Scan(&r.version, &r.next, &r.spec, &r.zone, &r.active))
	return r
}

func (f fixture) setNext(t *testing.T, at time.Time) {
	t.Helper()
	q := "UPDATE tl_schedules SET next_ms=? WHERE name=?"
	if f.dialect == "postgres" {
		// Mirror schedule publication when moving the cursor outside the API.
		q = "UPDATE tl_schedules SET next_ms=$1 WHERE name=$2 RETURNING pg_notify('tl_ready', '')"
	}
	_, err := f.db.ExecContext(t.Context(), q, at.UnixMilli(), f.name)
	check(t, err)
}

func versionedSchedule(t *testing.T, f fixture) {
	ctx := t.Context()
	job := tl.Job{Name: f.name, Cron: "@every 1h", Handler: func(context.Context, tl.Task) error { return nil }}
	initial := f.node(t, "initial", job)
	other := job
	other.Name += "-other"
	check(t, initial.Register(other))
	start(t, initial)()
	f.setNext(t, f.now(t).Add(40*time.Hour))
	original := f.schedule(t)
	if original.version != 1 {
		t.Fatal(original)
	}

	upgrade := job
	upgrade.ScheduleVersion = 2
	upgrade.Cron = "@every 2h"
	conflict := f.node(t, "batch", upgrade)
	other.TimeZone = "Asia/Shanghai"
	check(t, conflict.Register(other))
	if err := conflict.Start(ctx); !errors.Is(err, tl.ErrScheduleConflict) {
		t.Fatalf("expected schedule conflict, got %v", err)
	}
	if got := f.schedule(t); got != original {
		t.Fatal("partial batch update", got)
	}

	bump := job
	bump.ScheduleVersion = 2
	start(t, f.node(t, "bump", bump))()
	if got := f.schedule(t); got.version != 2 || got.next != original.next {
		t.Fatal("version bump reset cursor", got)
	}
	upgrade.ScheduleVersion = 3
	upgrade.Cron = "0 3 * * *"
	upgrade.TimeZone = "Asia/Shanghai"
	start(t, f.node(t, "update", upgrade))()
	updated := f.schedule(t)
	loc, err := time.LoadLocation(upgrade.TimeZone)
	check(t, err)
	at := time.UnixMilli(updated.next).In(loc)
	if updated.version != 3 || updated.zone != upgrade.TimeZone || at.Hour() != 3 || at.Minute() != 0 || at.After(f.now(t).Add(24*time.Hour)) {
		t.Fatal("wrong zone or next time", updated, at)
	}
	start(t, f.node(t, "restart", job))()
	start(t, f.node(t, "repeat", upgrade))()
	if got := f.schedule(t); got != updated {
		t.Fatal("restart reset schedule", got)
	}

	// Leave only the original replica running. Its @every rule and UTC zone
	// must both give way to the database's Shanghai calendar.
	stop := start(t, f.node(t, "original", job))
	missed := f.now(t).Add(-time.Minute)
	f.setNext(t, missed)
	eventually(t, func() bool { return f.schedule(t).next != missed.UnixMilli() })
	stop()
	if next := time.UnixMilli(f.schedule(t).next).In(loc); next.Hour() != 3 || next.Minute() != 0 {
		t.Fatal("old replica did not follow the published time zone", next)
	}

	// Competing deployments include a rollback to the original rule at v5.
	var wg sync.WaitGroup
	for i := range 4 {
		j := upgrade
		j.ScheduleVersion = 4
		if i%2 == 0 {
			j = job
			j.ScheduleVersion = 5
		}
		s := f.node(t, fmt.Sprint(i), j)
		wg.Go(func() {
			if err := s.Start(ctx); err != nil {
				t.Error(err)
				return
			}
			if err := s.Shutdown(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := f.schedule(t); got.version != 5 || got.spec != job.Cron || got.zone != "UTC" {
		t.Fatal("lost highest version", got)
	}
}

func rollingSchedule(t *testing.T, f fixture) {
	entered := make(chan tl.Task, 4)
	release := make(chan struct{})
	job := tl.Job{Name: f.name, Cron: "@every 1h", MaxAttempts: 2, RetryDelay: 25 * time.Millisecond, Handler: func(ctx context.Context, j tl.Task) error {
		entered <- j
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		if j.Attempt == 1 {
			return errors.New("retry")
		}
		return nil
	}}
	// Only the old application runs after deployment. It must use the new rule
	// even if its own Job still specifies the original interval.
	old := f.node(t, "old", job)
	start(t, old)
	newer := job
	newer.MaxAttempts = 1 // The original replica still creates runs with its own two-attempt policy.
	newer.ScheduleVersion = 2
	newer.Cron = "@every 2h"
	start(t, f.node(t, "new", newer))()
	missed := f.now(t).Truncate(time.Second).Add(-3*time.Hour - 10*time.Minute)
	f.setNext(t, missed)
	next := func() tl.Task {
		select {
		case j := <-entered:
			return j
		case <-time.After(4 * time.Second):
			t.Fatal("no task")
			return tl.Task{}
		}
	}
	first := next()
	if !first.ScheduledAt.Equal(missed) || f.schedule(t).next != missed.Add(4*time.Hour).UnixMilli() {
		t.Fatal("old instance used stale rule")
	}
	overdue := f.now(t).Truncate(time.Second).Add(-time.Minute)
	f.setNext(t, overdue)
	newer.ScheduleVersion = 3
	newer.Cron = "@every 3h"
	start(t, f.node(t, "newest", newer))()
	start(t, f.node(t, "restart", job))
	if got := f.schedule(t); got.next != overdue.UnixMilli() || got.active != first.RunID || got.version != 3 {
		t.Fatal("lost active run or overdue cursor", got)
	}
	close(release)
	retry := next()
	if retry.RunID != first.RunID || retry.Attempt != 2 {
		t.Fatal("overlap", retry)
	}
	second := next()
	if !second.ScheduledAt.Equal(overdue) || f.schedule(t).next != overdue.Add(3*time.Hour).UnixMilli() {
		t.Fatal("wrong catchup", second)
	}
	finished(t, old, first.RunID, "succeeded", "failed", "succeeded")
	finished(t, old, second.RunID, "succeeded", "failed", "succeeded")
	runs, err := old.Runs(t.Context(), f.name, 10)
	check(t, err)
	if len(runs) != 2 {
		t.Fatalf("expected two runs: %+v", runs)
	}
}

// Hold the upgrade uncommitted while a running replica reads the old
// calendar. Both versions have the same overdue next_ms, so the version
// check on the conditional UPDATE is what rejects the stale calculation.
func staleCalendar(t *testing.T, f fixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	pool, err := sql.Open(f.driver, os.Getenv(f.env))
	check(t, err)
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	local := f
	local.db = pool
	old := local.node(t, "old", tl.Job{Name: f.name, Cron: "@every 1h", Handler: func(context.Context, tl.Task) error { return nil }})
	start(t, old)
	// Pause polling so the next scan sees a committed overdue cursor and
	// an uncommitted rule change at the same time.
	conn, err := pool.Conn(ctx)
	check(t, err)
	defer conn.Close()
	missed := f.now(t).Truncate(time.Second).Add(-10 * time.Minute)
	f.setNext(t, missed)
	tx, err := f.db.BeginTx(ctx, nil)
	check(t, err)
	defer tx.Rollback()
	q := "UPDATE tl_schedules SET schedule_version=2,spec='@every 2h' WHERE name=?"
	if f.dialect == "postgres" {
		q = strings.Replace(q, "?", "$1", 1)
	}
	_, err = tx.ExecContext(ctx, q, f.name)
	check(t, err)
	check(t, conn.Close())
	// A blocked fire holds the only connection across multiple poll periods.
	for {
		if ctx.Err() != nil {
			t.Fatal("old replica did not attempt to advance the cursor")
		}
		if pool.Stats().InUse == 1 {
			time.Sleep(50 * time.Millisecond)
			if pool.Stats().InUse == 1 {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}
	check(t, tx.Commit())
	eventually(t, func() bool { return f.schedule(t).next != missed.UnixMilli() })
	if got := f.schedule(t); got.next != missed.Add(2*time.Hour).UnixMilli() {
		t.Fatal("stale calculation overwrote new interval", got)
	}
	runs, err := old.Runs(ctx, f.name, 5)
	check(t, err)
	if len(runs) != 1 || !runs[0].ScheduledAt.Equal(missed) {
		t.Fatal("expected one catch-up run", runs)
	}
}
