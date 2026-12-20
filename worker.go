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
			err = fmt.Errorf("handler panic: %v", v)
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn(ctx, t)
}

// heartbeat only extends a currently held lease. If ownership is uncertain,
// stop the handler and let the database arbitrate recovery.
func (s *Scheduler) heartbeat(ctx context.Context, c claim, stop context.CancelCauseFunc) {
	ticker := time.NewTicker(s.cfg.Lease / 3)
	defer ticker.Stop()
	until := c.until
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			if now.UnixMilli() >= until {
				stop(errLost)
				return
			}
			call, cancel := context.WithDeadline(ctx, time.UnixMilli(until))
			err := s.renew(call, c, now)
			cancel()
			if ctx.Err() != nil {
				return
			}
			if err != nil || time.Now().UnixMilli() >= until {
				s.report(ctx, "renew "+c.id, err)
				stop(errLost)
				return
			}
			until = now.Add(s.cfg.Lease).UnixMilli()
		}
	}
}

func (s *Scheduler) execute(parent context.Context, c claim) {
	if time.Now().UnixMilli() >= c.until {
		return
	}
	ctx, cancel := context.WithDeadline(parent, c.deadline)
	defer cancel()
	taskCtx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	done := make(chan struct{})
	go func() { defer close(done); s.heartbeat(taskCtx, c, stop) }()
	result := invoke(taskCtx, s.jobs[c.name].Handler, c.task)
	// Don't turn an acknowledged success into a failure just because the
	// process received a shutdown signal immediately after the effect.
	if !time.Now().Before(c.deadline) && result == nil {
		result = context.DeadlineExceeded
	}
	stop(nil)
	<-done
	if errors.Is(context.Cause(taskCtx), errLost) {
		return
	}
	// Give an interrupted claim a bounded chance to persist failure on shutdown.
	write, closeWrite := context.WithTimeout(context.WithoutCancel(parent), min(5*time.Second, s.cfg.Lease))
	defer closeWrite()
	err := s.resolve(write, c.candidate, result, false)
	if err != nil {
		s.cfg.Logger.WarnContext(write, "ticklease: result not committed", "run", c.id, "attempt", c.attempt, "error", err)
	} else if result != nil {
		s.cfg.Logger.WarnContext(write, "ticklease: attempt failed", "run", c.id, "attempt", c.attempt, "error", clean(result.Error()))
	}
}
