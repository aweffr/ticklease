package ticklease

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aweffr/ticklease/internal/cron"
)

// A version can change without changing the rule.
type rule struct {
	spec, zone string
	maxLateMS  int64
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
		if !validText(r.spec) || strings.Contains(r.spec, "TZ=") || len(r.spec) > 240 || strings.TrimSpace(r.spec) != r.spec {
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
	return s.db.transact(ctx, func(ctx context.Context, tx transaction) error {
		for _, name := range names {
			if err := tx.ensureSchedule(ctx, s.jobs[name]); err != nil {
				return fmt.Errorf("ticklease: initialize %s: %w", name, err)
			}
		}
		return nil
	})
}

func (tx transaction) ensureSchedule(ctx context.Context, d definition) error {
	// Version zero exists only inside the creating transaction. Insert before
	// locking so concurrent first starts don't both lock a missing row.
	init := `INSERT INTO tl_schedules (name,spec,zone_name,schedule_version,next_ms,active_run)
 VALUES (?,?,?,0,0,'')`
	init += tx.keepExisting("name")
	if _, err := tx.exec(ctx, init, d.name, d.spec, d.zone); err != nil {
		return err
	}
	var stored rule
	var version, next int64
	err := tx.row(ctx, `SELECT spec,zone_name,max_late_ms,schedule_version,next_ms
 FROM tl_schedules WHERE name=? FOR UPDATE`, d.name).Scan(&stored.spec, &stored.zone, &stored.maxLateMS, &version, &next)
	if err != nil {
		return err
	}
	previous := next
	changed := stored != d.rule
	if version == d.version && changed {
		return fmt.Errorf("%w at version %d: stored %q in %s (%dms grace), requested %q in %s (%dms grace)", ErrScheduleConflict, version, stored.spec, stored.zone, stored.maxLateMS, d.spec, d.zone, d.maxLateMS)
	}
	if version >= d.version {
		return nil
	}
	if version == 0 || stored.spec != d.spec || stored.zone != d.zone {
		// Take time after acquiring the lock. Preserve one overdue occurrence
		// and any active run, including retries, through a schedule change.
		now, err := tx.nowMillis(ctx)
		if err != nil {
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
	query := `UPDATE tl_schedules SET spec=?,zone_name=?,max_late_ms=?,schedule_version=?,next_ms=? WHERE name=?`
	if version == 0 || next < previous {
		query += tx.hint()
	}
	return tx.updateOne(ctx, query, d.spec, d.zone, d.maxLateMS, d.version, next, d.name)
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
	return queryAll(read, s.db, scanDueSchedule, `SELECT name,spec,zone_name,max_late_ms,schedule_version,next_ms,@now_ms FROM tl_schedules
 WHERE active_run='' AND name IN `+in+` AND next_ms<=@now_ms ORDER BY next_ms,name LIMIT ?`, append(args, batchSize)...)
}

func scanDueSchedule(row scanner) (dueSchedule, error) {
	var d dueSchedule
	err := row.Scan(&d.name, &d.spec, &d.zone, &d.maxLateMS, &d.version, &d.at, &d.now)
	return d, err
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
	at, next, err := cal.occurrence(due.at, due.now)
	if err != nil {
		return err
	}
	var r pendingRun
	if at <= due.now {
		r = s.newRun(d, cronOccurrence, strconv.FormatInt(at, 10), time.UnixMilli(at))
	}
	return s.candidateTx(ctx, func(ctx context.Context, tx transaction) error {
		// Always compare the original cursor. A skip advances it without
		// creating a run, an attempt, or a notification.
		query := `UPDATE tl_schedules SET next_ms=?, active_run=?
 WHERE name=? AND schedule_version=? AND next_ms=? AND next_ms<=@now_ms AND active_run=''`
		args := []any{next, r.id, due.name, due.version, due.at}
		if r.id != "" && due.maxLateMS > 0 {
			// A slow batch may have used up the remaining grace. Re-evaluate
			// on the next scan instead of creating an already stale occurrence.
			query += " AND @now_ms<=?"
			args = append(args, at+due.maxLateMS)
		}
		if err := tx.updateOne(ctx, query, args...); err != nil {
			return err
		}
		if r.id == "" {
			return nil
		}
		_, err := tx.insert(ctx, r)
		return err
	})
}

// occurrence returns the first instant inside the inclusive grace window
// and the cursor after coalescing. If both are in the future, skip this run.
func (c calendar) occurrence(cursor, now int64) (int64, int64, error) {
	at := cursor
	if c.maxLateMS > 0 && cursor < now-c.maxLateMS {
		// advance is exclusive. Subtract one storage tick to include the boundary.
		first := c.advance(cursor, time.UnixMilli(now-c.maxLateMS-1))
		if first.IsZero() || first.UnixMilli() <= cursor {
			return 0, 0, errors.New("no later occurrence")
		}
		at = first.UnixMilli()
		if at > now {
			return at, at, nil
		}
	}
	next := c.advance(at, time.UnixMilli(now))
	if next.IsZero() || next.UnixMilli() <= now {
		return 0, 0, errors.New("no later occurrence")
	}
	return at, next.UnixMilli(), nil
}
