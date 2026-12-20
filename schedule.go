package ticklease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aweffr/ticklease/internal/cron"
)

// A version can change without changing either field of the rule.
type rule struct {
	spec, zone string
}

type calendar struct {
	rule
	plan     cron.Schedule
	location *time.Location
}

func compileCalendar(name string, r rule) (calendar, error) {
	if r.zone == "" {
		r.zone = "UTC"
	}
	if r.zone == "Local" || len(r.zone) > 128 {
		return calendar{}, errors.New("ticklease: use an explicit IANA time zone")
	}
	if r.spec != "" {
		// All replicas must use the explicit job time zone.
		if clean(r.spec) != r.spec || strings.Contains(r.spec, "TZ=") || len(r.spec) > 240 || strings.TrimSpace(r.spec) != r.spec {
			return calendar{}, errors.New("ticklease: invalid cron, specify TimeZone separately")
		}
		if v, ok := strings.CutPrefix(r.spec, "@every "); ok {
			interval, err := time.ParseDuration(v)
			if err != nil || interval < time.Second || interval%time.Second != 0 {
				return calendar{}, errors.New("ticklease: @every needs positive whole seconds")
			}
		}
	}
	loc, err := time.LoadLocation(r.zone)
	if err != nil {
		return calendar{}, fmt.Errorf("ticklease: time zone: %w", err)
	}
	c := calendar{rule: r, location: loc}
	if r.spec == "" {
		return c, nil
	}
	c.plan, err = cron.ParseStandard(r.spec)
	if err != nil {
		return calendar{}, fmt.Errorf("ticklease: cron for %q: %w", name, err)
	}
	// Validate feasibility offline. The real first occurrence uses database time.
	if c.plan.Next(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
		return calendar{}, fmt.Errorf("ticklease: cron for %q has no next occurrence", name)
	}
	return c, nil
}

func (c calendar) next(after time.Time) time.Time { return c.plan.Next(after.In(c.location)).UTC() }

// advance skips missed intervals without shifting the original @every phase.
func (c calendar) advance(at int64, now time.Time) time.Time {
	if interval, ok := c.plan.(cron.ConstantDelaySchedule); ok {
		step := interval.Delay.Milliseconds()
		current := now.UnixMilli()
		return time.UnixMilli(current + step - (current-at)%step).UTC()
	}
	return c.next(now)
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
	if _, err := tx.ExecContext(ctx, s.bind(init), d.name, d.spec, d.zone); err != nil {
		return err
	}
	var stored rule
	var version, next int64
	err := tx.QueryRowContext(ctx, s.bind(`SELECT spec,zone_name,schedule_version,next_ms
 FROM tl_schedules WHERE name=? FOR UPDATE`), d.name).Scan(&stored.spec, &stored.zone, &version, &next)
	if err != nil {
		return err
	}
	changed := stored != d.rule
	if version == d.version && changed {
		return fmt.Errorf("%w at version %d: stored %q in %s, requested %q in %s", ErrScheduleConflict, version, stored.spec, stored.zone, d.spec, d.zone)
	}
	if version >= d.version {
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
	return exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_schedules SET spec=?,zone_name=?,schedule_version=?,next_ms=? WHERE name=?`), d.spec, d.zone, d.version, next, d.name))
}

type dueSchedule struct {
	name string
	rule
	version, at, now int64
}

func (s *Scheduler) dueSchedules(ctx context.Context, names []string) ([]dueSchedule, error) {
	in, args := filter(names)
	read, cancel := s.operation(ctx)
	defer cancel()
	rows, err := s.db.QueryContext(read, s.bind(`SELECT name,spec,zone_name,schedule_version,next_ms,@now_ms FROM tl_schedules
 WHERE active_run='' AND name IN `+in+` AND next_ms<=@now_ms ORDER BY next_ms,name LIMIT ?`), append(args, batchSize)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var list []dueSchedule
	for rows.Next() {
		var d dueSchedule
		if err := rows.Scan(&d.name, &d.spec, &d.zone, &d.version, &d.at, &d.now); err != nil {
			return nil, err
		}
		list = append(list, d)
	}
	return list, rows.Err()
}

func (s *Scheduler) fireDue(ctx context.Context, names []string) error {
	list, err := s.dueSchedules(ctx, names)
	if err != nil {
		return err
	}
	for _, due := range list {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.fire(ctx, due); err != nil && !errors.Is(err, errLost) {
			s.report(ctx, "fire "+due.name, err)
		}
	}
	return nil
}

func (s *Scheduler) fire(ctx context.Context, due dueSchedule) error {
	d := s.jobs[due.name]
	cal := d.calendar
	if due.rule != cal.rule {
		var err error
		cal, err = compileCalendar(due.name, due.rule)
		if err != nil {
			return err
		}
	}
	// Coalesce missed occurrences into the oldest outstanding occurrence.
	next := cal.advance(due.at, time.UnixMilli(due.now).UTC())
	if next.IsZero() || next.UnixMilli() <= due.at {
		return errors.New("no later occurrence")
	}
	id := s.runID("cron", due.name, strconv.FormatInt(due.at, 10))
	return s.transact(ctx, func(ctx context.Context, tx *sql.Tx) error {
		err := exactlyOne(tx.ExecContext(ctx, s.bind(`UPDATE tl_schedules SET next_ms=?, active_run=?
 WHERE name=? AND schedule_version=? AND next_ms=? AND next_ms<=@now_ms AND active_run=''`),
			next.UnixMilli(), id, due.name, due.version, due.at))
		if err != nil {
			return err
		}
		_, err = s.insert(ctx, tx, d, id, time.UnixMilli(due.at), 1, "")
		return err
	})
}
