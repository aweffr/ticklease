package ticklease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Migrate creates missing tables and indexes for a new installation.
// Run it as a deployment step before starting replicas. It never drops data.
func (s *Scheduler) Migrate(ctx context.Context) error {
	tables := []struct{ name, columns, index string }{
		{"tl_schedules", `name VARCHAR(120) PRIMARY KEY, spec VARCHAR(240) NOT NULL,
 zone_name VARCHAR(128) NOT NULL, schedule_version BIGINT NOT NULL, next_ms BIGINT NOT NULL,
 active_run VARCHAR(64) NOT NULL`, "next_ms, name"},
		{"tl_runs", `id VARCHAR(64) PRIMARY KEY, name VARCHAR(120) NOT NULL,
 scheduled_ms BIGINT NOT NULL, is_cron INTEGER NOT NULL, payload TEXT NOT NULL,
 status VARCHAR(16) NOT NULL, available_ms BIGINT NOT NULL, attempt INTEGER NOT NULL,
 max_attempts INTEGER NOT NULL, retry_ms BIGINT NOT NULL, timeout_ms BIGINT NOT NULL,
 worker_id VARCHAR(128) NOT NULL, last_error TEXT NOT NULL, finished_ms BIGINT NOT NULL`,
			"status, available_ms, id"},
		{"tl_attempts", `run_id VARCHAR(64) NOT NULL, num INTEGER NOT NULL,
 worker_id VARCHAR(128) NOT NULL, status VARCHAR(16) NOT NULL, error_text TEXT NOT NULL,
 started_ms BIGINT NOT NULL, finished_ms BIGINT NOT NULL,
 PRIMARY KEY(run_id,num)`, ""},
	}
	for _, t := range tables {
		var indexes []string
		if t.index != "" {
			indexes = append(indexes, t.name+"_due ("+t.index+")")
		}
		if t.name == "tl_runs" {
			indexes = append(indexes, "tl_runs_history (name, scheduled_ms, id)")
		}
		ddl := "CREATE TABLE IF NOT EXISTS " + t.name + " (" + t.columns
		if s.dialect == MySQL {
			for _, idx := range indexes {
				ddl += ", INDEX " + idx
			}
			ddl += ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
		} else {
			ddl += ")"
		}
		if _, err := s.db.ExecContext(ctx, s.bind(ddl)); err != nil {
			return fmt.Errorf("ticklease: create %s: %w", t.name, err)
		}
		if s.dialect == Postgres {
			for _, idx := range indexes {
				k := strings.IndexByte(idx, ' ')
				if _, err := s.db.ExecContext(ctx, s.bind("CREATE INDEX IF NOT EXISTS "+idx[:k]+" ON "+t.name+idx[k:])); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Validate every referenced column without fetching data or migrating on startup.
func (s *Scheduler) checkSchema(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, s.bind(`SELECT
 s.name,s.spec,s.zone_name,s.schedule_version,s.next_ms,s.active_run,
 r.id,r.name,r.scheduled_ms,r.is_cron,r.payload,r.status,r.available_ms,r.attempt,
 r.max_attempts,r.retry_ms,r.timeout_ms,r.worker_id,r.last_error,r.finished_ms,
 a.run_id,a.num,a.worker_id,a.status,a.error_text,a.started_ms,a.finished_ms
 FROM tl_schedules s CROSS JOIN tl_runs r CROSS JOIN tl_attempts a WHERE 1=0`))
	if err != nil {
		return err
	}
	return rows.Close()
}

// Now reads the writable database's current time in UTC at millisecond
// precision. Use it to compute an explicit deadline without the host clock.
// For immediate enqueue, pass time.Time{} instead (also inside EnqueueTx).
func (s *Scheduler) Now(ctx context.Context) (time.Time, error) {
	var ms int64
	if err := s.db.QueryRowContext(ctx, s.bind("SELECT @now_ms")).Scan(&ms); err != nil {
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
func (s *Scheduler) bind(q string) string {
	// tl_ is reserved for our table and index identifiers in these templates.
	// New validates the prefix before any SQL can be built.
	if s.cfg.TablePrefix != "" {
		q = strings.ReplaceAll(q, "tl_", s.cfg.TablePrefix+"_tl_")
	}
	if s.dialect == MySQL {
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

func filter(names []string) (string, []any) {
	args := make([]any, 0, len(names)+1)
	for _, name := range names {
		args = append(args, name)
	}
	return "(" + strings.Repeat("?,", len(names)-1) + "?)", args
}

var errLost = errors.New("ticklease: stale claim")

// exactlyOne turns a failed precondition into a transaction rollback.
func exactlyOne(r sql.Result, err error) error {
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

func (s *Scheduler) transact(parent context.Context, fn func(context.Context, *sql.Tx) error) error {
	ctx, cancel := s.operation(parent)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// ErrScheduleConflict means two deployments specified different schedules
// for the same name and version. Increment ScheduleVersion to change the rule.
var ErrScheduleConflict = errors.New("ticklease: schedule conflict")

// Lock in name order. An inconsistent definition must not publish any part
// of this deployment, including plans for newly registered jobs.
func (s *Scheduler) syncSchedules(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, name := range names {
		if err := s.ensureSchedule(ctx, tx, s.jobs[name]); err != nil {
			return fmt.Errorf("ticklease: initialize %s: %w", name, err)
		}
	}
	return tx.Commit()
}

func (s *Scheduler) ensureSchedule(ctx context.Context, tx *sql.Tx, d definition) error {
	// Version zero exists only inside the creating transaction. Insert before
	// locking so concurrent first starts don't both lock a missing row.
	init := `INSERT INTO tl_schedules (name,spec,zone_name,schedule_version,next_ms,active_run)
 VALUES (?,?,?,0,0,'')`
	if s.dialect == Postgres {
		init += " ON CONFLICT (name) DO NOTHING"
	} else {
		init += " ON DUPLICATE KEY UPDATE name=name"
	}
	if _, err := tx.ExecContext(ctx, s.bind(init), d.Name, d.Cron, d.TimeZone); err != nil {
		return err
	}
	var spec, zone string
	var version, next int64
	err := tx.QueryRowContext(ctx, s.bind(`SELECT spec,zone_name,schedule_version,next_ms
 FROM tl_schedules WHERE name=? FOR UPDATE`), d.Name).Scan(&spec, &zone, &version, &next)
	if err != nil {
		return err
	}
	changed := spec != d.Cron || zone != d.TimeZone
	if version == d.ScheduleVersion && changed {
		return fmt.Errorf("%w at version %d: stored %q in %s, requested %q in %s", ErrScheduleConflict, version, spec, zone, d.Cron, d.TimeZone)
	}
	if version >= d.ScheduleVersion {
		return nil
	}
	if version == 0 || changed {
		// Take time after acquiring the lock. Preserve one overdue occurrence
		// and any active run, including retries, through a schedule change.
		var now int64
		if err := tx.QueryRowContext(ctx, s.bind("SELECT @now_ms")).Scan(&now); err != nil {
			return err
		}
		if version == 0 || next > now {
			at := d.next(time.UnixMilli(now))
			if at.IsZero() {
				return errors.New("no future occurrence")
			}
			next = at.UnixMilli()
		}
	}
	return exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_schedules SET spec=?,zone_name=?,schedule_version=?,next_ms=? WHERE name=?`), d.Cron, d.TimeZone, d.ScheduleVersion, next, d.Name))
}

func (s *Scheduler) fireDue(ctx context.Context, names []string) error {
	in, args := filter(names)
	read, cancel := s.operation(ctx)
	defer cancel()
	rows, err := s.db.QueryContext(read, s.bind(`SELECT name,spec,zone_name,schedule_version,next_ms,@now_ms FROM tl_schedules
 WHERE active_run='' AND name IN `+in+` AND next_ms<=@now_ms ORDER BY next_ms,name LIMIT 64`), args...)
	if err != nil {
		return err
	}
	type due struct {
		name, spec, zone string
		version, at, now int64
	}
	var list []due
	defer rows.Close()
	for rows.Next() {
		var d due
		if err := rows.Scan(&d.name, &d.spec, &d.zone, &d.version, &d.at, &d.now); err != nil {
			return err
		}
		list = append(list, d)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, entry := range list {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// Only the calendar follows the database. The handler and execution
		// policy still come from this process's registration.
		d := s.jobs[entry.name]
		d.ScheduleVersion = entry.version
		if d.Cron != entry.spec || d.TimeZone != entry.zone {
			d.Cron, d.TimeZone = entry.spec, entry.zone
			if err := d.parseSchedule(); err != nil {
				s.report(ctx, "schedule "+entry.name, err)
				continue
			}
		}
		if err := s.fire(ctx, d, entry.at, time.UnixMilli(entry.now).UTC()); err != nil && !errors.Is(err, errLost) {
			s.report(ctx, "fire "+entry.name, err)
		}
	}
	return nil
}

func (s *Scheduler) fire(ctx context.Context, d definition, at int64, now time.Time) error {
	// Coalesce missed occurrences into the oldest outstanding occurrence.
	next := d.advance(at, now)
	if next.IsZero() || next.UnixMilli() <= at {
		return errors.New("no later occurrence")
	}
	id := s.runID("cron", d.Name, strconv.FormatInt(at, 10))
	return s.transact(ctx, func(ctx context.Context, tx *sql.Tx) error {
		err := exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_schedules SET next_ms=?, active_run=?
 WHERE name=? AND schedule_version=? AND next_ms=? AND next_ms<=@now_ms AND active_run=''`),
			next.UnixMilli(), id, d.Name, d.ScheduleVersion, at))
		if err != nil {
			return err
		}
		_, err = s.insert(ctx, tx, d, id, time.UnixMilli(at), 1, "")
		return err
	})
}

func (s *Scheduler) insert(ctx context.Context, db executor, d definition, id string, at time.Time, periodic int, payload string) (sql.Result, error) {
	// Both uses of a nil timestamp resolve to the same instant, on the same
	// connection as the INSERT. In particular EnqueueTx never borrows a second one.
	var ms any
	if !at.IsZero() {
		ms = at.UnixMilli()
	}
	query := `INSERT INTO tl_runs
 (id,name,scheduled_ms,is_cron,payload,status,available_ms,attempt,max_attempts,retry_ms,timeout_ms,worker_id,last_error,finished_ms)
 VALUES (?,?,COALESCE(?,@now_ms),?,?,'pending',COALESCE(?,@now_ms),0,?,?,?,'','',0)`
	if periodic == 0 {
		if s.dialect == Postgres {
			query += " ON CONFLICT (id) DO NOTHING"
		} else {
			query += " ON DUPLICATE KEY UPDATE id=id"
		}
	}
	return db.ExecContext(ctx, s.bind(query),
		id, d.Name, ms, periodic, payload, ms, d.MaxAttempts, d.RetryDelay.Milliseconds(), d.Timeout.Milliseconds())
}
