package ticklease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	_ "time/tzdata"
	"unicode/utf8"
)

func noop(context.Context, Task) error { return nil }

func TestValidation(t *testing.T) {
	db := new(sql.DB)
	for _, c := range []Config{{Concurrency: -1}, {Lease: time.Millisecond}, {PollInterval: -time.Second}, {WorkerID: "a\x00"}} {
		if _, err := New(MySQL(db), c); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
	if _, err := New(Database{Pool: db, Dialect: "other"}, Config{}); err == nil {
		t.Fatal("accepted invalid dialect")
	}
	s, err := New(MySQL(db), Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range []Job{
		{Name: "foo"}, {Name: "bad name", Handler: noop},
		{Name: "foo", Cron: "@every 0s", Handler: noop},
		{Name: "foo", Cron: "@every 1h", ScheduleVersion: -1, Handler: noop},
		{Name: "foo", Cron: "@every 1.1s", Handler: noop},
		{Name: "foo", Cron: "1 2 30 2 *", Handler: noop},
		{Name: "foo", Cron: "CRON_TZ=UTC", Handler: noop},
		{Name: "foo", Cron: "0 0 0 * * *", Handler: noop},
		{Name: "foo", TimeZone: "Local", Handler: noop},
		{Name: "foo", MaxAttempts: -1, Handler: noop},
	} {
		if err := s.Register(j); err == nil {
			t.Errorf("accepted %+v", j)
		}
	}
	j := Job{Name: "foo", Handler: noop}
	if err := s.Register(j); err != nil {
		t.Fatal(err)
	}
	if err := s.Register(j); err == nil {
		t.Error("duplicate registration")
	}
	if _, err := s.Enqueue(t.Context(), Request{Job: "foo", Key: "big", Payload: make([]byte, MaxPayloadBytes+1)}); err == nil {
		t.Error("oversized payload")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Run(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Run(ctx); err == nil {
		t.Error("second Run")
	}
}

func TestSchedules(t *testing.T) {
	s, _ := New(MySQL(new(sql.DB)), Config{})
	for _, j := range []Job{{Name: "report", Cron: "0 8 * * *", TimeZone: "Asia/Shanghai", Handler: noop}, {Name: "poll", Cron: "@every 10s", Handler: noop}} {
		if err := s.Register(j); err != nil {
			t.Fatal(err)
		}
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if next := s.jobs["report"].next(at); !next.Equal(at.AddDate(0, 0, 1)) {
		t.Fatal(next)
	}
	d := s.jobs["poll"]
	for _, seconds := range []int{0, 1, 9, 10, 11, 901, 1234567} {
		got := d.advance(at.UnixMilli(), at.Add(time.Duration(seconds)*time.Second+time.Millisecond))
		want := at.Add(time.Duration(seconds/10+1) * 10 * time.Second)
		if !got.Equal(want) {
			t.Errorf("late by %ds: %s want %s", seconds, got, want)
		}
	}
}

func TestBudget(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("nil wrapped")
	}
	for max := 1; max <= 10; max++ {
		for n := 1; n <= max; n++ {
			r := candidate{attempt: n, runPolicy: runPolicy{maxAttempts: max, retryMS: 50}}
			e := errors.New("temporary")
			for _, result := range []attemptResult{handlerResult(e), {status: StatusExpired}} {
				o := r.outcome(result, 100)
				if n < max && (o.status != "pending" || o.available != 150 || o.finished != 0) {
					t.Fatal(o)
				}
				if n == max && (o.status != "failed" || o.finished != 100) {
					t.Fatal(o)
				}
			}
			terminal := handlerResult(fmt.Errorf("wrapped: %w", Permanent(e)))
			if o := r.outcome(terminal, 100); o.status != "failed" {
				t.Fatal(o)
			}
			if o := r.outcome(handlerResult(nil), 100); o.status != "succeeded" || o.finished != 100 {
				t.Fatal(o)
			}
		}
	}
}

func TestPortableSQLAndErrors(t *testing.T) {
	q := "UPDATE x SET a=? WHERE b=?"
	for _, tc := range []struct {
		d    string
		want string
	}{{mysql, q}, {postgres, "UPDATE x SET a=$1 WHERE b=$2"}} {
		s, _ := New(Database{Pool: new(sql.DB), Dialect: tc.d}, Config{DisableNotify: true})
		if got := s.db.bind(q); got != tc.want {
			t.Fatal(got)
		}
	}
	got := handlerResult(errors.New("\x00\xff" + strings.Repeat("中", 2000))).message
	if !utf8.ValidString(got) || strings.ContainsRune(got, 0) || len(got) > 4096 {
		t.Fatal("invalid error text")
	}
	s, _ := New(MySQL(new(sql.DB)), Config{})
	if s.runID(oneShot, "a", "42") == s.runID(cronOccurrence, "a", "42") {
		t.Fatal("key spaces overlap")
	}
}

func TestTablePrefix(t *testing.T) {
	for _, dialect := range []string{mysql, postgres} {
		for _, bad := range []string{"9abc", "_a", "A", "a-b", "a.b", "a ", "账单", "a\x00", "a\n", "a;DROP TABLE tl_runs", "a'--", strings.Repeat("a", 47)} {
			if _, err := New(Database{Pool: new(sql.DB), Dialect: dialect}, Config{DisableNotify: true, TablePrefix: bad}); err == nil || !strings.Contains(err.Error(), "TablePrefix") {
				t.Errorf("%s accepted %q or returned the wrong error: %v", dialect, bad, err)
			}
		}
		for _, prefix := range []string{"", "a", "tenant_02", "tl_a", strings.Repeat("a", 46)} {
			s, err := New(Database{Pool: new(sql.DB), Dialect: dialect}, Config{DisableNotify: true, TablePrefix: prefix})
			if err != nil {
				t.Fatal(err)
			}
			base := "tl_"
			if prefix != "" {
				base = prefix + "_tl_"
			}
			got := s.db.bind("CREATE INDEX tl_schedules_due ON tl_schedules (next_ms, name)")
			if got != "CREATE INDEX "+base+"schedules_due ON "+base+"schedules (next_ms, name)" {
				t.Fatal(got)
			}
			const original = "efe70e677cf1cb89a70d19280eac12d0c3698490f959a3b0978740c6dded732a"
			if (s.runID(oneShot, "a", "42") == original) != (prefix == "") {
				t.Fatal("unexpected run ID namespace", prefix)
			}
		}
	}
}

func TestRunIDNamespaceWithBinaryKey(t *testing.T) {
	base, _ := New(MySQL(new(sql.DB)), Config{})
	tenant, _ := New(MySQL(new(sql.DB)), Config{TablePrefix: "once"})
	if base.runID(oneShot, "once", "x\x00y") == tenant.runID(oneShot, "x", "y") {
		t.Fatal("a binary key impersonated another namespace")
	}
}

func TestCanceledStart(t *testing.T) {
	s, err := New(Database{Pool: new(sql.DB), Dialect: postgres}, Config{DisableNotify: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Register(Job{Name: "job", Handler: noop}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(t.Context()); err == nil {
		t.Fatal("second Start succeeded")
	}
}

func TestCronMaxLateness(t *testing.T) {
	now := time.Date(2026, 1, 5, 10, 5, 15, 0, time.UTC)
	cursor := now.Add(-5*time.Minute - 15*time.Second)
	for _, spec := range []string{"@every 1m", "* * * * *"} {
		for _, tc := range []struct {
			grace time.Duration
			want  time.Time
		}{
			{0, cursor},
			{15*time.Second - time.Millisecond, cursor.Add(6 * time.Minute)},
			{15 * time.Second, cursor.Add(5 * time.Minute)},
			{15*time.Second + time.Millisecond, cursor.Add(5 * time.Minute)},
			{75 * time.Second, cursor.Add(4 * time.Minute)},
		} {
			c, err := compileCalendar("test", rule{spec: spec, maxLateMS: tc.grace.Milliseconds()})
			if err != nil {
				t.Fatal(err)
			}
			at, next, err := c.occurrence(cursor.UnixMilli(), now.UnixMilli())
			if err != nil || at != tc.want.UnixMilli() || next != cursor.Add(6*time.Minute).UnixMilli() {
				t.Fatalf("%s %s: at=%v next=%v err=%v", spec, tc.grace, time.UnixMilli(at), time.UnixMilli(next), err)
			}
		}
	}
	s, _ := New(MySQL(new(sql.DB)), Config{})
	for _, job := range []Job{
		{Name: "negative", Handler: noop, Cron: "@hourly", CronMaxLateness: -time.Second},
		{Name: "precision", Handler: noop, Cron: "@hourly", CronMaxLateness: time.Microsecond},
		{Name: "no-cron", Handler: noop, CronMaxLateness: time.Minute},
	} {
		if err := s.Register(job); err == nil {
			t.Fatal("accepted", job.Name)
		}
	}
}
