package ticklease

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// ErrConflict means the payload differs or the caller supplied a non-zero
// schedule time that differs from the original time at millisecond resolution.
var ErrConflict = errors.New("ticklease: conflicting use of an enqueue key")

// MaxPayloadBytes is the largest payload whose Base64 encoding fits a
// MySQL TEXT column. PostgreSQL uses the same limit for portability.
const MaxPayloadBytes = 65_535 / 4 * 3

// Request describes a one-shot run. Job and Key together identify the run.
type Request struct {
	Job     string    // Registered job name.
	Key     string    // Non-empty business key, stable across retries.
	At      time.Time // Zero means as soon as possible, using database time.
	Payload []byte    // Up to MaxPayloadBytes bytes. Compared byte-for-byte on replay.
}

// Enqueue returns the original run ID on replay, even after completion.
// Different payloads or explicit times (to the millisecond) return ErrConflict.
// A zero At never changes an existing schedule.
func (s *Scheduler) Enqueue(ctx context.Context, req Request) (string, error) {
	id, err := s.enqueue(ctx, nil, req)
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

func (s *Scheduler) enqueue(ctx context.Context, tx *sql.Tx, req Request) (string, error) {
	s.mu.RLock()
	d, ok := s.jobs[req.Job]
	s.mu.RUnlock()
	switch {
	case !ok:
		return "", fmt.Errorf("ticklease: unregistered job %q", req.Job)
	case req.Key == "":
		return "", errors.New("ticklease: enqueue key must not be empty")
	case len(req.Payload) > MaxPayloadBytes:
		return "", fmt.Errorf("ticklease: payload exceeds %d bytes", MaxPayloadBytes)
	}
	r := s.newRun(d, oneShot, req.Key, req.At)
	r.payload = base64.StdEncoding.EncodeToString(req.Payload)
	return s.db.enqueue(ctx, tx, r)
}

// runSource is also the stored is_cron value.
type runSource int

const (
	oneShot        runSource = 0
	cronOccurrence runSource = 1
)

type pendingRun struct {
	id, name, payload string
	source            runSource
	at                time.Time
	runPolicy
}

func (s *Scheduler) newRun(d definition, source runSource, key string, at time.Time) pendingRun {
	return pendingRun{
		id: s.runID(source, d.name, key), name: d.name,
		source: source, at: at, runPolicy: d.runPolicy,
	}
}

// Keep existing IDs for the default tables. Distinct namespaces must not
// collide when their handlers use RunID to deduplicate at a shared service.
func (s *Scheduler) runID(source runSource, name, key string) string {
	kind := "once"
	if source == cronOccurrence {
		kind = "cron"
	}
	if s.db.prefix != "" {
		kind = "ns\x00" + s.db.prefix + "\x00" + kind
	}
	sum := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + key))
	return hex.EncodeToString(sum[:])
}

func (s session) insert(ctx context.Context, r pendingRun) (sql.Result, error) {
	// Both uses of a nil timestamp resolve to the same instant, on the same
	// connection as the INSERT. In particular EnqueueTx never borrows a second one.
	var ms any
	if !r.at.IsZero() {
		ms = r.at.UnixMilli()
	}
	query := `INSERT INTO tl_runs
 (id,name,scheduled_ms,is_cron,payload,status,available_ms,attempt,max_attempts,retry_ms,timeout_ms,worker_id,last_error,finished_ms)
 VALUES (?,?,COALESCE(?,@now_ms),?,?,?,COALESCE(?,@now_ms),0,?,?,?,'','',0)`
	if r.source == oneShot {
		query += s.keepExisting("id")
	}
	return s.exec(ctx, query,
		r.id, r.name, ms, r.source, r.payload, StatusPending, ms, r.maxAttempts, r.retryMS, r.timeoutMS)
}

func (db store) enqueue(ctx context.Context, tx *sql.Tx, r pendingRun) (string, error) {
	q := db.session
	if tx != nil {
		q = db.in(tx)
	}
	query := "SELECT scheduled_ms,payload FROM tl_runs WHERE id=?"
	match := func(query string) (string, error) {
		var stored string
		var at int64
		if err := q.row(ctx, query, r.id).Scan(&at, &stored); err != nil {
			return "", err
		}
		if r.payload != stored || (!r.at.IsZero() && at != r.at.UnixMilli()) {
			return "", ErrConflict
		}
		return r.id, nil
	}
	// An upsert on an existing MySQL row would hold an exclusive lock
	// until commit and could prevent a running job from renewing its lease.
	// The request fields are immutable, so a visible match needs no lock.
	if db.dialect == MySQL && tx != nil {
		if existing, err := match(query); !errors.Is(err, sql.ErrNoRows) {
			return existing, err
		}
	}
	res, err := q.insert(ctx, r)
	if err != nil {
		return "", err
	}
	// Read in a separate statement: a concurrent insert that caused a
	// PostgreSQL conflict might not be visible in the INSERT's snapshot.
	if db.dialect == Postgres {
		n, err := res.RowsAffected()
		if err != nil {
			return "", err
		}
		if n == 1 {
			return r.id, nil
		}
	} else {
		// MySQL CLIENT_FOUND_ROWS can report 1 even on a duplicate. A locking
		// read sees the current row even in a repeatable-read transaction.
		query += " FOR UPDATE"
	}
	return match(query)
}
