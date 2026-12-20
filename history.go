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

// Request describes a one-shot run. Job and Key together identify the run.
type Request struct {
	Job     string    // Registered job name.
	Key     string    // Non-empty business key, stable across retries.
	At      time.Time // Zero means as soon as possible, using database time.
	Payload []byte    // Up to 49,149 bytes. Compared byte-for-byte on replay.
}

// Enqueue returns the original run ID on replay, even after completion.
// Different payloads or explicit times (to the millisecond) return ErrConflict.
// A zero At never changes an existing schedule.
func (s *Scheduler) Enqueue(ctx context.Context, req Request) (string, error) {
	id, err := s.enqueue(ctx, s.db, req)
	if err == nil {
		s.wake()
	}
	return id, err
}

// EnqueueTx applies the same replay rules as Enqueue within tx. Only the
// caller commits or rolls back. Deduplication covers the job, not other writes.
// MySQL requires READ COMMITTED or stronger to avoid dirty reads.
// Enqueue near commit: concurrent inserts invisible to a MySQL snapshot
// can require a row lock until the caller ends the transaction.
func (s *Scheduler) EnqueueTx(ctx context.Context, tx *sql.Tx, req Request) (string, error) {
	if tx == nil {
		return "", errors.New("ticklease: nil transaction")
	}
	return s.enqueue(ctx, tx, req)
}

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Scheduler) enqueue(ctx context.Context, db executor, req Request) (string, error) {
	s.mu.RLock()
	d, ok := s.jobs[req.Job]
	s.mu.RUnlock()
	switch {
	case !ok:
		return "", fmt.Errorf("ticklease: unregistered job %q", req.Job)
	case req.Key == "":
		return "", errors.New("ticklease: enqueue key must not be empty")
	case len(req.Payload) > 49149:
		return "", errors.New("ticklease: payload exceeds 49149 bytes")
	}
	id := s.runID("once", req.Job, req.Key)
	data := base64.StdEncoding.EncodeToString(req.Payload)
	query := "SELECT scheduled_ms,payload FROM tl_runs WHERE id=?"
	match := func(query string) (string, error) {
		var stored string
		var at int64
		if err := db.QueryRowContext(ctx, s.bind(query), id).Scan(&at, &stored); err != nil {
			return "", err
		}
		if data != stored || (!req.At.IsZero() && at != req.At.UnixMilli()) {
			return "", ErrConflict
		}
		return id, nil
	}
	// An upsert on an existing MySQL row would hold an exclusive lock
	// until commit and could prevent a running job from renewing its lease.
	// The request fields are immutable, so a visible match needs no lock.
	if _, transactional := db.(*sql.Tx); s.dialect == MySQL && transactional {
		if existing, err := match(query); !errors.Is(err, sql.ErrNoRows) {
			return existing, err
		}
	}
	res, err := s.insert(ctx, db, d, id, req.At, 0, data)
	if err != nil {
		return "", err
	}
	// Read in a separate statement: a concurrent insert that caused a
	// PostgreSQL conflict might not be visible in the INSERT's snapshot.
	if s.dialect == Postgres {
		n, err := res.RowsAffected()
		if err != nil {
			return "", err
		}
		if n == 1 {
			return id, nil
		}
	} else {
		// MySQL CLIENT_FOUND_ROWS can report 1 even on a duplicate. A locking
		// read sees the current row even in a repeatable-read transaction.
		query += " FOR UPDATE"
	}
	return match(query)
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
