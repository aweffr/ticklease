package ticklease

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

type candidate struct {
	id, name                       string
	attempt, maxAttempts, periodic int
	at, retryMS, timeoutMS         int64
}

type claim struct {
	candidate
	task  Task
	until int64
}

// Candidate reads don't hold locks. Only the conditional UPDATE can win.
func (s *Scheduler) dispatch(ctx context.Context, names []string, slots chan struct{}, wg *sync.WaitGroup) error {
	now := time.Now().UnixMilli()
	in, args := filter(names, now)
	// Separate scans let expired leases reach a terminal state even if this
	// process's handler slots are all occupied.
	for _, state := range []string{StatusRunning, StatusPending} {
		if state == StatusPending && len(slots) == cap(slots) {
			break
		}
		read, cancel := s.operation(ctx)
		rows, err := s.db.QueryContext(read, s.bind(`SELECT id,name,attempt,max_attempts,is_cron,scheduled_ms,retry_ms,timeout_ms
 FROM tl_runs WHERE name IN `+in+` AND available_ms<=? AND status=? ORDER BY available_ms,id LIMIT 64`), append(args, state)...)
		if err != nil {
			cancel()
			return err
		}
		list, err := candidates(rows)
		cancel()
		if err != nil {
			return err
		}
		for _, r := range list {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if state == StatusRunning {
				err := s.resolve(ctx, r, nil, true)
				if err != nil && !errors.Is(err, errLost) {
					s.report(ctx, "recover "+r.id, err)
				}
				continue
			}
			if len(slots) == cap(slots) {
				break
			}
			c, err := s.acquire(ctx, r)
			if err != nil {
				if !errors.Is(err, errLost) {
					s.report(ctx, "claim "+r.id, err)
				}
				continue
			}
			slots <- struct{}{}
			wg.Go(func() {
				defer func() { <-slots }()
				s.execute(ctx, c)
			})
		}
	}
	return nil
}

func candidates(rows *sql.Rows) ([]candidate, error) {
	defer rows.Close()
	var out []candidate
	for rows.Next() {
		var r candidate
		if err := rows.Scan(&r.id, &r.name, &r.attempt, &r.maxAttempts, &r.periodic, &r.at, &r.retryMS, &r.timeoutMS); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Scheduler) acquire(ctx context.Context, r candidate) (claim, error) {
	c := claim{candidate: r}
	c.attempt++
	c.task = Task{RunID: r.id, Name: r.name, Attempt: c.attempt, ScheduledAt: time.UnixMilli(r.at).UTC()}
	err := s.transact(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := time.Now()
		c.until = now.Add(s.cfg.Lease).UnixMilli()
		err := exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_runs
 SET status='running',attempt=attempt+1,available_ms=?,worker_id=?
 WHERE id=? AND status='pending' AND attempt=? AND attempt<max_attempts AND available_ms<=?`),
			c.until, s.cfg.WorkerID, r.id, r.attempt, now.UnixMilli()))
		if err != nil {
			return err
		}
		var payload string
		if err := tx.QueryRowContext(ctx, s.bind("SELECT payload FROM tl_runs WHERE id=?"), r.id).Scan(&payload); err != nil {
			return err
		}
		c.task.Payload, err = base64.StdEncoding.DecodeString(payload)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, s.bind(`INSERT INTO tl_attempts
 (run_id,num,worker_id,status,error_text,started_ms,finished_ms) VALUES (?,?,?,'running','',?,0)`), r.id, c.attempt, s.cfg.WorkerID, now.UnixMilli())
		return err
	})
	return c, err
}

func (s *Scheduler) renew(ctx context.Context, c claim, now time.Time) error {
	return exactlyOne(s.db.ExecContext(ctx, s.bind(`UPDATE tl_runs SET available_ms=?
 WHERE id=? AND attempt=? AND status='running' AND worker_id=? AND available_ms>?`),
		now.Add(s.cfg.Lease).UnixMilli(), c.id, c.attempt, s.cfg.WorkerID, now.UnixMilli()))
}

func clean(msg string) string {
	if len(msg) > 4096 {
		msg = msg[:4096]
	}
	return strings.ToValidUTF8(strings.ReplaceAll(msg, "\x00", "?"), "?")
}

type outcome struct {
	run, attempt, message string
	available, finished   int64
}

func decide(r candidate, err error, expired bool, now int64) outcome {
	o := outcome{run: StatusSucceeded, attempt: StatusSucceeded, finished: now}
	if err == nil && !expired {
		return o
	}
	o.run = StatusFailed
	if expired {
		o.attempt = StatusExpired
		o.message = "lease expired before completion"
	} else {
		o.attempt = StatusFailed
		o.message = clean(err.Error())
		if o.message == "" {
			o.message = "handler failed"
		}
	}
	var permanentError permanent
	if r.attempt < r.maxAttempts && !errors.As(err, &permanentError) {
		o.run = StatusPending
		o.available = now + r.retryMS
		o.finished = 0
	}
	return o
}

// resolve linearizes heartbeat vs recovery and late completion vs takeover.
// The run counter is never reset. It fences a stale worker even if two
// processes happen to use the same WorkerID.
func (s *Scheduler) resolve(ctx context.Context, r candidate, result error, expired bool) error {
	return s.transact(ctx, func(ctx context.Context, tx *sql.Tx) error {
		now := time.Now().UnixMilli()
		o := decide(r, result, expired, now)
		guard := " AND available_ms>? AND worker_id=?"
		args := []any{o.run, o.available, o.finished, o.message, r.id, r.attempt, now}
		if expired {
			guard = " AND available_ms<=?"
		} else {
			args = append(args, s.cfg.WorkerID)
		}
		err := exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_runs
 SET status=?,available_ms=?,finished_ms=?,last_error=?
 WHERE id=? AND status='running' AND attempt=?`+guard), args...))
		if err != nil {
			return err
		}
		err = exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_attempts SET status=?,error_text=?,finished_ms=?
 WHERE run_id=? AND num=? AND status='running'`), o.attempt, o.message, now, r.id, r.attempt))
		if err != nil {
			return fmt.Errorf("ticklease: missing attempt for %s/%d: %v", r.id, r.attempt, err)
		}
		if r.periodic != 0 && o.finished != 0 {
			err = exactlyOne(tx.ExecContext(ctx, s.bind("UPDATE tl_schedules SET active_run='' WHERE name=? AND active_run=?"), r.name, r.id))
			if err != nil {
				return fmt.Errorf("ticklease: cannot release schedule %s: %v", r.name, err)
			}
		}
		return nil
	})
}
