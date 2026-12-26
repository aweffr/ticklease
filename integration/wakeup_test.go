package integration_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
)

// Isolate the local wake path: neither PostgreSQL hints nor a poll should
// rescue a missed local wake. Event-driven timers are tested separately.
func wakeup(t *testing.T, f fixture) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	defer cancel()
	entered := make(chan string, 80)
	release := make(chan struct{})
	var active atomic.Int32
	var overlap atomic.Bool
	s, err := tl.New(f.source(f.db), tl.Config{DisableNotify: true, Concurrency: 1, PollInterval: time.Hour})
	check(t, err)
	check(t, s.Register(tl.Job{Name: f.name, Handler: func(ctx context.Context, j tl.Task) error {
		n := active.Add(1)
		defer active.Add(-1)
		if n > 1 {
			overlap.Store(true)
		}
		entered <- j.RunID
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}))
	enqueue := func(key string) string {
		id, err := s.Enqueue(ctx, tl.Request{Job: f.name, Key: key})
		check(t, err)
		return id
	}
	next := func() string {
		select {
		case id := <-entered:
			return id
		case <-ctx.Done():
			t.Fatal("pending jobs waited for the next poll")
			return ""
		}
	}
	first := enqueue("first")
	start(t, s)
	if next() != first {
		t.Fatal("unexpected first run")
	}
	// The initial query had only one result. All notifications below arrive
	// while the worker is occupied, and the backlog spans multiple pages.
	ids := map[string]bool{}
	for i := range 70 {
		ids[enqueue(fmt.Sprint(i))] = true
	}
	close(release)
	for range 70 {
		id := next()
		if !ids[id] {
			t.Fatal("duplicate or early claim", id)
		}
		delete(ids, id)
	}
	if overlap.Load() {
		t.Fatal("exceeded concurrency")
	}
	finished(t, s, first, "succeeded", "succeeded")
	// Once idle, only a local enqueue can wake this worker.
	_, err = s.Enqueue(ctx, tl.Request{Job: f.name, Key: "later", At: f.now(t).Add(time.Hour)})
	check(t, err)
	idle := enqueue("idle")
	if next() != idle {
		t.Fatal("claimed future job")
	}
	finished(t, s, idle, "succeeded", "succeeded")
	// With a one-hour tick, an idle scheduler must leave the pool alone.
	f.db.SetMaxOpenConns(1)
	defer f.db.SetMaxOpenConns(0)
	conn, err := f.db.Conn(ctx)
	check(t, err)
	defer conn.Close()
	waits := f.db.Stats().WaitCount
	time.Sleep(100 * time.Millisecond)
	if f.db.Stats().WaitCount != waits {
		t.Fatal("idle worker kept querying")
	}
}

func burst(t *testing.T, f fixture) {
	times := make(chan time.Time, 12)
	s, err := tl.New(f.source(f.db), tl.Config{})
	check(t, err)
	check(t, s.Register(tl.Job{Name: f.name, Handler: func(context.Context, tl.Task) error {
		times <- time.Now()
		time.Sleep(50 * time.Millisecond)
		return nil
	}}))
	for i := range 12 {
		_, err := s.Enqueue(t.Context(), tl.Request{Job: f.name, Key: fmt.Sprint(i)})
		check(t, err)
	}
	begin := time.Now()
	stop := start(t, s)
	var offsets []int64
	for range 12 {
		select {
		case tm := <-times:
			offsets = append(offsets, tm.Sub(begin).Milliseconds())
		case <-time.After(5 * time.Second):
			t.Fatal("burst timed out")
		}
	}
	stop()
	t.Logf("12 jobs, 4 slots, 50ms each; starts (ms): %v", offsets)
}
