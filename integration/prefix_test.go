package integration_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

func tablePrefix(t *testing.T, f fixture) {
	ctx := t.Context()
	at := f.now(t).Truncate(time.Second).Add(-time.Minute)
	type tenant struct {
		prefix, spec, id string
		s                *tl.Scheduler
	}
	var tenants []tenant
	for _, spec := range []string{"@every 1h", "@every 2h"} {
		prefix := "team_" + strings.ToLower(rand.Text())
		prefix += strings.Repeat("x", 46-len(prefix)) // Exercise the longest index name.
		s, err := tl.New(f.source(f.db), tl.Config{
			TablePrefix: prefix, WorkerID: prefix, PollInterval: 25 * time.Millisecond,
		})
		check(t, err)
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			drop := fmt.Sprintf("DROP TABLE IF EXISTS %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", prefix)
			_, err := f.db.ExecContext(cleanup, drop)
			if err != nil {
				t.Error(err)
			}
		})
		check(t, s.Migrate(ctx))
		check(t, s.Migrate(ctx))
		check(t, s.Register(tl.Job{
			Name: f.name, Cron: spec, MaxAttempts: 2, RetryDelay: 25 * time.Millisecond,
			Handler: func(_ context.Context, task tl.Task) error {
				if len(task.Payload) == 0 {
					return nil // Cron
				}
				if string(task.Payload) != prefix {
					return tl.Permanent(errors.New("wrong tenant"))
				}
				if task.Attempt == 1 {
					return errors.New("retry once")
				}
				return nil
			},
		}))
		id, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: "same-key", Payload: []byte(prefix)})
		check(t, err)
		tenants = append(tenants, tenant{prefix, spec, id, s})
	}
	if tenants[0].id == tenants[1].id {
		t.Fatal("shared external idempotency key across table prefixes")
	}
	for _, team := range tenants {
		start(t, team.s)
	}

	// Force the same instant in both schedules, without waiting for an hour.
	for _, team := range tenants {
		finished(t, team.s, team.id, "succeeded", "failed", "succeeded")
		q := fmt.Sprintf("UPDATE %s_tl_schedules SET next_ms=%d", team.prefix, at.UnixMilli())
		if f.dialect == "postgres" {
			q += " RETURNING pg_notify('" + team.prefix + "_tl_ready','')"
		}
		_, err := f.db.ExecContext(ctx, q)
		check(t, err)
	}
	for _, team := range tenants {
		eventually(t, func() bool {
			runs, err := team.s.Runs(ctx, f.name, 3)
			check(t, err)
			if len(runs) < 2 || runs[1].Status != tl.StatusSucceeded {
				return false
			}
			if len(runs) != 2 || runs[0].ID != team.id || !runs[1].ScheduledAt.Equal(at) ||
				runs[0].WorkerID != team.prefix || runs[1].WorkerID != team.prefix {
				t.Fatalf("%s: unexpected history %+v", team.prefix, runs)
			}
			return true
		})
		var spec string
		var runs, attempts int
		query := fmt.Sprintf(`SELECT spec, (SELECT COUNT(*) FROM %[1]s_tl_runs),
 (SELECT COUNT(*) FROM %[1]s_tl_attempts) FROM %[1]s_tl_schedules WHERE active_run=''`, team.prefix)
		check(t, f.db.QueryRowContext(ctx, query).Scan(&spec, &runs, &attempts))
		if spec != team.spec || runs != 2 || attempts != 3 {
			t.Fatalf("%s: spec=%q runs=%d attempts=%d", team.prefix, spec, runs, attempts)
		}
	}
}
