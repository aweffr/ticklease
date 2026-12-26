package ticklease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const batchSize = 64

// Notifications are hints. A full channel already guarantees a pending check.
func (s *Scheduler) wake() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

const safetyInterval = 30 * time.Second

// nextDelay uses the same predicates and statement clock as the candidate
// reads. Running.available_ms is the lease expiry. Exclude pending work when
// full, otherwise an overdue queue would keep a saturated worker spinning.
func (s *Scheduler) nextDelay(ctx context.Context, names, periodic []string, free bool) time.Duration {
	in, args := filter(names)
	// A separate min per status permits a first-row lookup on tl_runs_due.
	// PostgreSQL LEAST ignores NULL inputs. Send one statement for all minima.
	query := "SELECT @now_ms, LEAST((SELECT min(available_ms) FROM tl_runs WHERE status='running' AND name IN " + in + ")"
	if free {
		query += ", (SELECT min(available_ms) FROM tl_runs WHERE status='pending' AND name IN " + in + ")"
		args = append(args, args...)
	}
	if len(periodic) > 0 {
		list, more := filter(periodic)
		query += ", (SELECT min(next_ms) FROM tl_schedules WHERE active_run='' AND name IN " + list + ")"
		args = append(args, more...)
	}
	query += ")"
	var now int64
	var next sql.NullInt64
	read, cancel := s.operation(ctx)
	defer cancel()
	before := time.Now()
	if err := s.db.row(read, query, args...).Scan(&now, &next); err != nil {
		s.report(ctx, "next deadline", err)
		return s.cfg.PollInterval
	}
	if !next.Valid || next.Int64 >= now+safetyInterval.Milliseconds() {
		return safetyInterval
	}
	if next.Int64 <= now {
		// A lost race or locked row should not cause a zero-delay busy loop.
		return 25 * time.Millisecond
	}
	return max(time.Millisecond, time.Duration(next.Int64-now)*time.Millisecond-time.Since(before))
}

func (s *Scheduler) loop(ctx, tasks context.Context, names, periodic []string) {
	if s.db.notify {
		done := make(chan struct{})
		go func() { defer close(done); s.monitor(ctx) }()
		defer func() { <-done }()
	} else if s.db.dialect == postgres {
		s.cfg.Logger.InfoContext(ctx, "ticklease: notifications disabled", "worker", s.cfg.WorkerID)
	}
	timer := time.NewTimer(s.cfg.PollInterval)
	defer timer.Stop()
	var safety <-chan time.Time
	if s.db.notify {
		ticker := time.NewTicker(safetyInterval)
		defer ticker.Stop()
		safety = ticker.C
	}
	// The dispatcher owns the count. A worker releases its slot only after
	// persisting the result. No worker waits for the dispatcher to exit.
	finished := make(chan runSource, s.cfg.Concurrency)
	active := 0
	launch := func(c claim) {
		active++
		go func() {
			defer func() { finished <- c.source }()
			s.execute(tasks, c)
		}()
	}
	poll, pending := true, true
	healthy := false
	var deadline time.Time
	replan := false
	for ctx.Err() == nil {
		if s.db.notify {
			next := s.Stats().NotifyState == NotifyHealthy
			if next != healthy {
				healthy = next
				poll, pending = true, true
				if healthy {
					timer.Stop()
					deadline = time.Time{}
				} else {
					timer.Reset(s.cfg.PollInterval)
				}
			}
		}
		if poll {
			replan = true
			s.fireDue(ctx, periodic)
			s.recoverExpired(ctx, names)
			poll = false
		}
		// Only this goroutine receives from finished. Reclaim already released
		// slots together so one candidate page can fill them without waiting.
		for range len(finished) {
			source := <-finished
			active--
			replan = replan || source == cronOccurrence
		}
		if pending && active < s.cfg.Concurrency {
			pending = s.dispatch(ctx, names, s.cfg.Concurrency-active, launch)
			// Yield between full pages so a busy queue cannot stall maintenance.
			if pending && active < s.cfg.Concurrency {
				s.wake()
			}
		}
		// When slots turn over under sustained backlog, keep the existing
		// maintenance deadline. New hints can advance it, never postpone it.
		if healthy && (replan || !pending) {
			delay := s.nextDelay(ctx, names, periodic, active < s.cfg.Concurrency)
			if delay < safetyInterval && (deadline.IsZero() || delay < time.Until(deadline)) {
				deadline = time.Now().Add(delay)
				timer.Reset(delay)
			}
			replan = false
		}
		select {
		case <-ctx.Done():
		case <-safety:
			poll, pending = true, true
		case <-timer.C:
			deadline = time.Time{}
			if !healthy {
				timer.Reset(s.cfg.PollInterval)
			}
			poll, pending = true, true
		case <-s.ready:
			replan = true
			pending = true
		case source := <-finished:
			active--
			// Resolving a Cron occurrence can expose an overdue schedule even
			// while other slots continue draining an unrelated backlog.
			replan = source == cronOccurrence
		}
	}
	for range active {
		<-finished
	}
}

func (s *Scheduler) report(ctx context.Context, op string, err error) {
	if err == nil || ctx.Err() != nil {
		return
	}
	// Bound the key space to operation names, never run IDs. The caller that
	// loses a specific result still gets a separate per-attempt warning.
	kind, _, _ := strings.Cut(op, " ")
	now := time.Now()
	s.mu.Lock()
	if s.lastReport == nil {
		s.lastReport = make(map[string]time.Time)
	}
	last := s.lastReport[kind]
	if now.Sub(last) < time.Minute {
		s.mu.Unlock()
		return
	}
	s.lastReport[kind] = now
	s.mu.Unlock()
	s.cfg.Logger.ErrorContext(ctx, "ticklease: "+op, "worker", s.cfg.WorkerID, "error", databaseError(err))
}

// Driver messages can include connection parameters or offending row values.
func databaseError(err error) string {
	for _, known := range []error{errLost, context.DeadlineExceeded, context.Canceled, sql.ErrNoRows} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	var state interface{ SQLState() string }
	if errors.As(err, &state) {
		return "SQLSTATE " + state.SQLState()
	}
	return fmt.Sprintf("%T", err)
}

func (s *Scheduler) fireDue(ctx context.Context, names []string) {
	if len(names) == 0 {
		return
	}
	list, err := s.dueSchedules(ctx, names)
	if err != nil {
		s.report(ctx, "schedule", err)
		return
	}
	for _, due := range list {
		if ctx.Err() != nil {
			return
		}
		if err := s.fire(ctx, due); err != nil && !errors.Is(err, errLost) {
			s.report(ctx, "fire "+due.name, err)
		}
	}
}

// Expired leases must be recovered even when all local slots are occupied.
func (s *Scheduler) recoverExpired(ctx context.Context, names []string) {
	list, err := s.dueRuns(ctx, names, StatusRunning)
	if err != nil {
		s.report(ctx, "recover", err)
		return
	}
	expired := attemptResult{status: StatusExpired, message: "lease expired before completion"}
	for _, r := range list {
		if ctx.Err() != nil {
			return
		}
		if err := s.resolve(ctx, r, expired); err != nil && !errors.Is(err, errLost) {
			s.report(ctx, "recover "+r.id, err)
		}
	}
}

// Return whether a slot release or another page may uncover more work.
func (s *Scheduler) dispatch(ctx context.Context, names []string, free int, launch func(claim)) bool {
	list, err := s.dueRuns(ctx, names, StatusPending)
	if err != nil {
		s.report(ctx, "dispatch", err)
		return false
	}
	claimed := 0
	for _, r := range list {
		if ctx.Err() != nil {
			return false
		}
		if claimed == free {
			return true
		}
		c, err := s.acquire(ctx, r)
		if err != nil {
			if !errors.Is(err, errLost) {
				s.report(ctx, "claim "+r.id, err)
			}
			continue
		}
		launch(c)
		claimed++
	}
	return claimed > 0 && len(list) == batchSize
}
