package ticklease

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Permanent marks an error as terminal even if more attempts are available.
// Passing nil returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

type permanent struct{ error }

func (e permanent) Unwrap() error { return e.error }

func handlerResult(err error) attemptResult {
	if err == nil {
		return attemptResult{status: StatusSucceeded}
	}
	msg := err.Error()
	if len(msg) > 4096 {
		msg = msg[:4096]
	}
	msg = strings.ToValidUTF8(strings.ReplaceAll(msg, "\x00", "?"), "?")
	if msg == "" {
		msg = "handler failed"
	}
	var terminal permanent
	return attemptResult{status: StatusFailed, message: msg, permanent: errors.As(err, &terminal)}
}

func invoke(ctx context.Context, fn func(context.Context, Task) error, t Task) (result attemptResult) {
	defer func() {
		if v := recover(); v != nil {
			result = handlerResult(fmt.Errorf("handler panic: %v", v))
		}
	}()
	if err := ctx.Err(); err != nil {
		return handlerResult(err)
	}
	// Error, As and Unwrap are user code too. Snapshot the error inside the
	// recovery boundary before passing it to the store or the logger.
	return handlerResult(fn(ctx, t))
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
	task := Task{RunID: c.id, Name: c.name, Attempt: c.attempt, ScheduledAt: time.UnixMilli(c.at).UTC(), Payload: c.payload}
	result := invoke(taskCtx, s.jobs[c.name].handler, task)
	// Don't turn an acknowledged success into a failure just because the
	// process received a shutdown signal immediately after the effect.
	if time.Until(deadline) <= 0 && result.status == StatusSucceeded {
		result = handlerResult(context.DeadlineExceeded)
	}
	stop(nil)
	<-done
	if errors.Is(context.Cause(taskCtx), errLost) {
		return
	}
	// Give an interrupted claim a bounded chance to persist failure on shutdown.
	write := context.WithoutCancel(parent) // resolve applies its own transaction timeout.
	err := s.resolve(write, c.candidate, result)
	if err != nil {
		s.cfg.Logger.WarnContext(write, "ticklease: result not committed", "run", c.id, "attempt", c.attempt, "error", databaseError(err))
	} else if result.status == StatusFailed {
		s.cfg.Logger.WarnContext(write, "ticklease: attempt failed", "run", c.id, "attempt", c.attempt, "error", result.message)
	}
}
