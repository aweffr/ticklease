package ticklease

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"time"
)

// ErrConflict means the payload differs or the caller supplied a non-zero
// schedule time that differs from the original time at millisecond resolution.
var ErrConflict = errors.New("ticklease: conflicting use of an enqueue key")

// Enqueue schedules a one-shot run. A zero time means now. Retrying with the
// same name and key returns the original ID, even after completion. A key is
// scoped to a job name and must be non-empty. Payloads are limited to 49,149 bytes.
// Reuse the same payload and explicit time across retries to avoid ErrConflict.
// A zero time skips the time comparison and never reschedules an existing run.
func (s *Scheduler) Enqueue(ctx context.Context, name, key string, at time.Time, payload []byte) (string, error) {
	return s.enqueue(ctx, nil, name, key, at, payload)
}

// EnqueueTx inserts a one-shot run in the caller's transaction. Roll back
// the entire transaction on ANY error, including a duplicate key. Unlike
// Enqueue, this method never reads outside the transaction to resolve a
// conflicting insert. The caller is responsible for committing.
func (s *Scheduler) EnqueueTx(ctx context.Context, tx *sql.Tx, name, key string, at time.Time, payload []byte) (string, error) {
	if tx == nil {
		return "", errors.New("ticklease: nil transaction")
	}
	return s.enqueue(ctx, tx, name, key, at, payload)
}

func (s *Scheduler) enqueue(ctx context.Context, tx *sql.Tx, name, key string, at time.Time, payload []byte) (string, error) {
	s.mu.RLock()
	d, ok := s.jobs[name]
	s.mu.RUnlock()
	switch {
	case !ok:
		return "", fmt.Errorf("ticklease: unregistered job %q", name)
	case key == "":
		return "", errors.New("ticklease: enqueue key must not be empty")
	case len(payload) > 49149:
		return "", errors.New("ticklease: payload exceeds 49149 bytes")
	}
	id := s.runID("once", name, key)
	data := base64.StdEncoding.EncodeToString(payload)
	ms := at.UnixMilli()
	if at.IsZero() {
		ms = time.Now().UnixMilli()
	}
	if tx != nil {
		if err := s.insert(ctx, tx, d, id, ms, 0, data); err != nil {
			return "", err
		}
		return id, nil
	}
	err := s.insert(ctx, s.db, d, id, ms, 0, data)
	if err == nil {
		return id, nil
	}
	// Resolve both a duplicate insert and an ambiguous commit without relying
	// on driver-specific error codes.
	var stored string
	var scheduled int64
	lookup := s.db.QueryRowContext(ctx, s.bind("SELECT scheduled_ms,payload FROM tl_runs WHERE id=?"), id).Scan(&scheduled, &stored)
	if lookup != nil {
		return "", err
	}
	if data != stored || (!at.IsZero() && scheduled != ms) {
		return "", ErrConflict
	}
	return id, nil
}

// Values for Run.Status and Attempt.Status.
const (
	StatusPending   = "pending"   // Run only, waiting for its first claim or retry.
	StatusRunning   = "running"   // Claimed and not yet resolved.
	StatusSucceeded = "succeeded" // Successful completion.
	StatusFailed    = "failed"    // Failed attempt or terminally failed run.
	StatusExpired   = "expired"   // Attempt only, lease expired without a result.
)

// Run is one occurrence. Timestamps are UTC. AvailableAt is the next claim
// time for pending runs and the lease expiry for running ones. It is zero
// for terminal runs. Attempt counts committed claims, including crashes.
// WorkerID is the most recent claimant and may remain set after completion.
type Run struct {
	ID, Name, Status, LastError, WorkerID string
	Attempt, MaxAttempts                  int
	ScheduledAt, AvailableAt, FinishedAt  time.Time
}

// Attempt is one durable claim, including claims whose process crashed.
// Number starts at 1. For StatusExpired, FinishedAt is the UTC detection time.
type Attempt struct {
	Number                  int
	WorkerID, Status, Error string
	StartedAt, FinishedAt   time.Time
}

const runQuery = `SELECT id,name,status,last_error,worker_id,attempt,max_attempts,
 scheduled_ms,available_ms,finished_ms FROM tl_runs`

func scanRun(row interface{ Scan(...any) error }) (Run, error) {
	var r Run
	var scheduled, available, finished int64
	err := row.Scan(&r.ID, &r.Name, &r.Status, &r.LastError, &r.WorkerID, &r.Attempt, &r.MaxAttempts, &scheduled, &available, &finished)
	if err != nil {
		return Run{}, err
	}
	r.ScheduledAt = time.UnixMilli(scheduled).UTC()
	if finished != 0 {
		r.FinishedAt = time.UnixMilli(finished).UTC()
	} else {
		r.AvailableAt = time.UnixMilli(available).UTC()
	}
	return r, nil
}

// GetRun returns sql.ErrNoRows if id is unknown.
func (s *Scheduler) GetRun(ctx context.Context, id string) (Run, error) {
	return scanRun(s.db.QueryRowContext(ctx, s.bind(runQuery+" WHERE id=?"), id))
}

// Runs lists up to limit occurrences (1..1000) in descending scheduled order.
func (s *Scheduler) Runs(ctx context.Context, name string, limit int) ([]Run, error) {
	if limit < 1 || limit > 1000 {
		return nil, errors.New("ticklease: limit must be 1..1000")
	}
	rows, err := s.db.QueryContext(ctx, s.bind(runQuery+" WHERE name=? ORDER BY scheduled_ms DESC,id DESC LIMIT ?"), name, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := []Run{}
	for rows.Next() {
		r, err := scanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, r)
	}
	return runs, rows.Err()
}

// Attempts returns the full history of a run in increasing attempt order.
func (s *Scheduler) Attempts(ctx context.Context, id string) ([]Attempt, error) {
	rows, err := s.db.QueryContext(ctx, s.bind(`SELECT num,worker_id,status,error_text,started_ms,finished_ms
 FROM tl_attempts WHERE run_id=? ORDER BY num`), id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []Attempt{}
	for rows.Next() {
		var a Attempt
		var start, end int64
		if err := rows.Scan(&a.Number, &a.WorkerID, &a.Status, &a.Error, &start, &end); err != nil {
			return nil, err
		}
		a.StartedAt = time.UnixMilli(start).UTC()
		if end != 0 {
			a.FinishedAt = time.UnixMilli(end).UTC()
		}
		result = append(result, a)
	}
	return result, rows.Err()
}
