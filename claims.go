package ticklease

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"time"
)

type candidate struct {
	id, name string
	attempt  int
	source   runSource
	at       int64
	runPolicy
}

type claim struct {
	candidate
	payload []byte
	until   time.Time // local monotonic safety deadline, never stored or compared to database timestamps
}

const batchSize = 64

// Candidate reads don't hold locks. Only the conditional UPDATE can win.
func (s *Scheduler) dueRuns(ctx context.Context, names []string, state string) ([]candidate, error) {
	in, args := filter(names)
	read, cancel := s.operation(ctx)
	defer cancel()
	rows, err := s.db.query(read, `SELECT id,name,attempt,max_attempts,is_cron,scheduled_ms,retry_ms,timeout_ms
 FROM tl_runs WHERE name IN `+in+` AND available_ms<=@now_ms AND status=? ORDER BY available_ms,id LIMIT ?`, append(args, state, batchSize)...)
	if err != nil {
		return nil, err
	}
	return candidates(rows)
}

// Expired leases must be recovered even when all local slots are occupied.
func (s *Scheduler) recoverExpired(ctx context.Context, names []string) error {
	list, err := s.dueRuns(ctx, names, StatusRunning)
	if err != nil {
		return err
	}
	expired := attemptResult{status: StatusExpired, message: "lease expired before completion"}
	for _, r := range list {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.resolve(ctx, r, expired); err != nil && !errors.Is(err, errLost) {
			s.report(ctx, "recover "+r.id, err)
		}
	}
	return nil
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

func candidates(rows *sql.Rows) ([]candidate, error) {
	defer rows.Close()
	var out []candidate
	for rows.Next() {
		var r candidate
		if err := rows.Scan(&r.id, &r.name, &r.attempt, &r.maxAttempts, &r.source, &r.at, &r.retryMS, &r.timeoutMS); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Scheduler) acquire(ctx context.Context, r candidate) (claim, error) {
	c := claim{candidate: r}
	c.attempt++
	err := s.candidateTx(ctx, func(ctx context.Context, tx transaction) error {
		c.until = s.leaseDeadline()
		err := tx.updateOne(ctx, `UPDATE tl_runs
 SET status=?,attempt=attempt+1,available_ms=@now_ms+?,worker_id=?
 WHERE id=? AND status=? AND attempt=? AND attempt<max_attempts AND available_ms<=@now_ms`,
			StatusRunning, s.cfg.Lease.Milliseconds(), s.cfg.WorkerID, r.id, StatusPending, r.attempt)
		if err != nil {
			return err
		}
		var payload string
		var expiry int64
		if err := tx.row(ctx, "SELECT payload,available_ms FROM tl_runs WHERE id=?", r.id).Scan(&payload, &expiry); err != nil {
			return err
		}
		c.payload, err = base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return err
		}
		_, err = tx.exec(ctx, `INSERT INTO tl_attempts
 (run_id,num,worker_id,status,error_text,started_ms,finished_ms) VALUES (?,?,?,?,'',?,0)`,
			r.id, c.attempt, s.cfg.WorkerID, StatusRunning, expiry-s.cfg.Lease.Milliseconds())
		return err
	})
	return c, err
}

// Lock only the claimed row, never a batch or a handler. Read the clock in
// a subsequent statement: a blocked statement's timestamp predates its wait.
func (tx transaction) lockClaim(ctx context.Context, r candidate) error {
	var one int
	err := tx.row(ctx, `SELECT 1 FROM tl_runs
 WHERE id=? AND status=? AND attempt=? FOR UPDATE`, r.id, StatusRunning, r.attempt).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return errLost
	}
	return err
}

func (s *Scheduler) renew(ctx context.Context, c claim) (time.Time, error) {
	var next time.Time
	err := s.candidateTx(ctx, func(ctx context.Context, tx transaction) error {
		if err := tx.lockClaim(ctx, c.candidate); err != nil {
			return err
		}
		// Measure from the renewal statement, excluding the row lock wait.
		// Otherwise a long wait can schedule another renewal in the same ms.
		next = s.leaseDeadline()
		lease := s.cfg.Lease.Milliseconds()
		return tx.updateOne(ctx, `UPDATE tl_runs SET available_ms=@now_ms+?
 WHERE id=? AND attempt=? AND status=? AND worker_id=?
 AND available_ms>@now_ms AND available_ms<@now_ms+?`,
			lease, c.id, c.attempt, StatusRunning, s.cfg.WorkerID, lease)
	})
	return next, err
}

// Only the result of one attempt crosses from the handler or lease
// recovery into persistence. The run may still have attempts left.
type attemptResult struct {
	status, message string
	permanent       bool
}

type outcome struct {
	status              string
	available, finished int64
}

func (r candidate) outcome(result attemptResult, now int64) outcome {
	if result.status == StatusSucceeded {
		return outcome{status: StatusSucceeded, finished: now}
	}
	if !result.permanent && r.attempt < r.maxAttempts {
		return outcome{status: StatusPending, available: now + r.retryMS}
	}
	return outcome{status: StatusFailed, finished: now}
}

// resolve linearizes heartbeat vs recovery and late completion vs takeover.
// The run counter is never reset. It fences a stale worker even if two
// processes happen to use the same WorkerID.
func (s *Scheduler) resolve(ctx context.Context, r candidate, result attemptResult) error {
	return s.candidateTx(ctx, func(ctx context.Context, tx transaction) error {
		if err := tx.lockClaim(ctx, r); err != nil {
			return err
		}
		now, err := tx.nowMillis(ctx)
		if err != nil {
			return err
		}
		o := r.outcome(result, now)
		guard := " AND available_ms>@now_ms AND worker_id=?"
		args := []any{o.status, o.available, o.finished, result.message, r.id, StatusRunning, r.attempt}
		if result.status == StatusExpired {
			guard = " AND available_ms<=@now_ms"
		} else {
			args = append(args, s.cfg.WorkerID)
		}
		err = tx.updateOne(ctx, `UPDATE tl_runs
 SET status=?,available_ms=?,finished_ms=?,last_error=?
 WHERE id=? AND status=? AND attempt=?`+guard, args...)
		if err != nil {
			return err
		}
		err = tx.updateOne(ctx, `UPDATE tl_attempts SET status=?,error_text=?,finished_ms=?
 WHERE run_id=? AND num=? AND status=?`, result.status, result.message, now, r.id, r.attempt, StatusRunning)
		if err != nil {
			return fmt.Errorf("ticklease: missing attempt for %s/%d: %v", r.id, r.attempt, err)
		}
		if r.source == cronOccurrence && o.finished != 0 {
			err = tx.updateOne(ctx, "UPDATE tl_schedules SET active_run='' WHERE name=? AND active_run=?", r.name, r.id)
			if err != nil {
				return fmt.Errorf("ticklease: cannot release schedule %s: %v", r.name, err)
			}
		}
		return nil
	})
}
