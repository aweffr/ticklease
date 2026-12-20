package ticklease

import (
	"context"
	"errors"
	"fmt"
	"time"
)

func invoke(ctx context.Context, fn func(context.Context, Task) error, t Task) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = errors.New(clean(fmt.Sprintf("handler panic: %v", v)))
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Error, As and Unwrap are user code too. Snapshot the error inside the
	// recovery boundary before passing it to the store or the logger.
	result := fn(ctx, t)
	if result == nil {
		return nil
	}
	summary := errors.New(clean(result.Error()))
	var terminal permanent
	if errors.As(result, &terminal) {
		return Permanent(summary)
	}
	return summary
}

// Start measuring before the database statement. Round down by another
// millisecond to cover the database's timestamp truncation. The monotonic
// reading only limits local work; SQL always decides ownership.
func (s *Scheduler) leaseDeadline() time.Time {
	return time.Now().Add(s.cfg.Lease.Truncate(time.Millisecond) - time.Millisecond)
}

// heartbeat only extends a currently held lease. If ownership is uncertain,
// stop the handler and let the database arbitrate recovery.
func (s *Scheduler) heartbeat(ctx context.Context, c claim, stop context.CancelCauseFunc) {
	// Account for time spent claiming the row or waiting for a renewal.
	lead := s.cfg.Lease - s.cfg.Lease/3
	until := c.until
	timer := time.NewTimer(time.Until(until.Add(-lead)))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if time.Until(until) <= 0 {
				stop(errLost)
				return
			}
			call, cancel := context.WithDeadline(ctx, until)
			next, err := s.renew(call, c)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil || time.Until(until) <= 0 {
				stop(errLost)
				s.report(context.WithoutCancel(ctx), "renew "+c.id, err)
				return
			}
			until = next
			timer.Reset(time.Until(until.Add(-lead)))
		}
	}
}

func (s *Scheduler) execute(parent context.Context, c claim) {
	if time.Until(c.until) <= 0 {
		return
	}
	deadline := time.Now().Add(time.Duration(c.timeoutMS) * time.Millisecond)
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	taskCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	done := make(chan struct{})
	go func() { defer close(done); s.heartbeat(taskCtx, c, stop) }()
	result := invoke(taskCtx, s.jobs[c.name].handler, c.task)
	// Don't turn an acknowledged success into a failure just because the
	// process received a shutdown signal immediately after the effect.
	if time.Until(deadline) <= 0 && result == nil {
		result = context.DeadlineExceeded
	}
	stop(nil)
	<-done
	if errors.Is(context.Cause(taskCtx), errLost) {
		return
	}
	// Give an interrupted claim a bounded chance to persist failure on shutdown.
	write := context.WithoutCancel(parent) // resolve applies its own transaction timeout.
	err := s.resolve(write, c.candidate, result, false)
	if err != nil {
		s.cfg.Logger.WarnContext(write, "ticklease: result not committed", "run", c.id, "attempt", c.attempt, "error", err)
	} else if result != nil {
		s.cfg.Logger.WarnContext(write, "ticklease: attempt failed", "run", c.id, "attempt", c.attempt, "error", clean(result.Error()))
	}
}
