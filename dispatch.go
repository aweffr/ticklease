package ticklease

import (
	"context"
	"errors"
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

func (s *Scheduler) loop(ctx, tasks context.Context, names, periodic []string) {
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	// The dispatcher owns the count. A worker releases its slot only after
	// persisting the result. No worker waits for the dispatcher to exit.
	finished := make(chan struct{}, s.cfg.Concurrency)
	active := 0
	launch := func(c claim) {
		active++
		go func() {
			defer func() { finished <- struct{}{} }()
			s.execute(tasks, c)
		}()
	}
	poll, pending := true, true
	for ctx.Err() == nil {
		if poll {
			s.fireDue(ctx, periodic)
			s.recoverExpired(ctx, names)
			poll = false
		}
		if pending && active < s.cfg.Concurrency {
			pending = s.dispatch(ctx, names, s.cfg.Concurrency-active, launch)
			// Yield between full pages so a busy queue cannot stall maintenance.
			if pending && active < s.cfg.Concurrency {
				s.wake()
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
			poll, pending = true, true
		case <-s.ready:
			pending = true
		case <-finished:
			active--
		}
	}
	for range active {
		<-finished
	}
}

func (s *Scheduler) report(ctx context.Context, op string, err error) {
	if err != nil && ctx.Err() == nil {
		s.cfg.Logger.ErrorContext(ctx, "ticklease: "+op, "worker", s.cfg.WorkerID, "error", err)
	}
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
