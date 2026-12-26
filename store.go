package ticklease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aweffr/ticklease/internal/driver"
)

type executor interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

type sqlConn struct{ executor }

func (c sqlConn) Row(ctx context.Context, q string, args ...any) driver.Row {
	return c.QueryRowContext(ctx, q, args...)
}

// Tx is the transaction view accepted by EnqueueTx. Use SQLTx or postgres.Tx.
type Tx = driver.Tx

// SQLTx adapts a caller-owned transaction without taking commit or rollback authority.
func SQLTx(tx *sql.Tx) Tx {
	if tx == nil {
		return nil
	}
	return sqlConn{tx}
}

// Only the pool can start a transaction or scan a batch. A transaction
// receives the same SQL binding rules, with no way to re-enter the pool.
type store struct {
	pool *sql.DB
	session
}

type session struct {
	conn    Tx
	notify  bool
	dialect string
	prefix  string
}

// Only a transaction can perform a conditional update and commit the
// accompanying history or cursor change atomically.
type transaction struct{ session }

func (db store) in(tx Tx) session {
	q := db.session
	q.conn = tx
	return q
}

func (db store) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return db.pool.QueryContext(ctx, db.bind(query), args...)
}

type scanner interface{ Scan(...any) error }

// Finish reading and release the connection before a caller can try to
// claim a candidate. This also works with a single-connection pool.
func queryAll[T any](ctx context.Context, db store, scan func(scanner) (T, error), query string, args ...any) ([]T, error) {
	rows, err := db.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []T{}
	for rows.Next() {
		value, err := scan(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, value)
	}
	return result, rows.Err()
}

func (q session) row(ctx context.Context, query string, args ...any) driver.Row {
	return q.conn.Row(ctx, q.bind(query), args...)
}

func (q session) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return q.conn.ExecContext(ctx, q.bind(query), args...)
}

func (q session) nowMillis(ctx context.Context) (int64, error) {
	var ms int64
	err := q.row(ctx, "SELECT @now_ms").Scan(&ms)
	return ms, err
}

// Now reads the writable database's current time in UTC at millisecond
// precision. Use it to compute an explicit deadline without the host clock.
// For immediate enqueue, pass time.Time{} instead (also inside EnqueueTx).
func (s *Scheduler) Now(ctx context.Context) (time.Time, error) {
	ms, err := s.db.nowMillis(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("ticklease: read database clock: %w", err)
	}
	return time.UnixMilli(ms).UTC(), nil
}

// Both expressions are constant within a statement, independent of the
// session's time zone, and advance even inside a long-running transaction.
const (
	mysqlMillis    = "(TIMESTAMPDIFF(MICROSECOND,'1970-01-01 00:00:00',UTC_TIMESTAMP(6)) DIV 1000)"
	postgresMillis = "CAST(FLOOR(EXTRACT(EPOCH FROM statement_timestamp()) * 1000) AS BIGINT)"
)

// Only internal SQL templates pass through bind. None contain quoted '?'.
func (s session) bind(q string) string {
	// tl_ is reserved for our table and index identifiers in these templates.
	// New validates the prefix before any SQL can be built.
	if s.prefix != "" {
		q = strings.ReplaceAll(q, "tl_", s.prefix+"_tl_")
	}
	if s.dialect == mysql {
		return strings.ReplaceAll(q, "@now_ms", mysqlMillis)
	}
	q = strings.ReplaceAll(q, "@now_ms", postgresMillis)
	var b strings.Builder
	i := 0
	for _, r := range q {
		if r == '?' {
			i++
			b.WriteByte('$')
			b.WriteString(strconv.Itoa(i))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// keepExisting applies only to replayable inserts. A cron occurrence uses
// a strict INSERT in the same transaction that advances its cursor.
func (s session) keepExisting(key string) string {
	if s.dialect == postgres {
		return " ON CONFLICT (" + key + ") DO NOTHING"
	}
	return " ON DUPLICATE KEY UPDATE " + key + "=" + key
}

func filter(names []string) (string, []any) {
	args := make([]any, 0, len(names)+2)
	for _, name := range names {
		args = append(args, name)
	}
	return "(" + strings.Repeat("?,", len(names)-1) + "?)", args
}

var errLost = errors.New("ticklease: stale claim")

// A failed precondition must roll back the whole transaction.
func (s transaction) updateOne(ctx context.Context, query string, args ...any) error {
	r, err := s.exec(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errLost
	}
	return nil
}

// Each candidate gets a separate deadline. A blocked row must not consume
// the entire lease or indefinitely delay the rest of the batch.
func (s *Scheduler) operation(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, min(5*time.Second, s.cfg.Lease/2))
}

func (s *Scheduler) candidateTx(parent context.Context, fn func(context.Context, transaction) error) error {
	ctx, cancel := s.operation(parent)
	defer cancel()
	return s.db.transact(ctx, fn)
}

func (db store) transact(ctx context.Context, fn func(context.Context, transaction) error) error {
	tx, err := db.pool.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(ctx, transaction{db.in(SQLTx(tx))}); err != nil {
		return err
	}
	return tx.Commit()
}

// RETURNING evaluates the hint only on affected rows. bind scopes tl_ready
// with the same validated prefix as the tables. Delivery waits for COMMIT.
func (q session) hint() string {
	if q.notify {
		return " RETURNING pg_notify('tl_ready', '')"
	}
	return ""
}
