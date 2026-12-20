// Package ticklease runs durable jobs on MySQL and PostgreSQL without a leader.
// Multiple processes may share the same database. Handlers must tolerate
// re-execution: use Task.RunID as an idempotency key for external effects.
package ticklease

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aweffr/ticklease/internal/cron"
)

// Dialect selects the schema and bind parameter syntax.
type Dialect string

const (
	MySQL    Dialect = "mysql"
	Postgres Dialect = "postgres"
)

// Config's zero value uses a one-second poll, a 30-second lease, four
// concurrent handlers, a generated worker ID, and slog.Default().
type Config struct {
	PollInterval time.Duration // At least 1 ms.
	Lease        time.Duration // At least 300 ms. Allow for database latency and scheduler pauses.
	Concurrency  int           // Maximum concurrent handlers per process (1..1024).
	WorkerID     string        // Optional diagnostic ID, up to 128 UTF-8 bytes.
	Logger       *slog.Logger
	// TablePrefix "orders" selects orders_tl_* tables and indexes. Empty uses
	// tl_*. Use 1..46 lowercase ASCII letters, digits or _, starting with a letter.
	TablePrefix string
}

// Job defines one registered handler. Cron is optional. MaxAttempts includes
// the initial claim and defaults to three. RetryDelay defaults to one second.
// Timeout limits each attempt separately and defaults to five minutes.
type Job struct {
	Name            string // Unique across jobs sharing a database.
	Cron            string // Five fields or a descriptor. Leave empty for one-shot jobs.
	TimeZone        string // IANA time zone, defaults to UTC.
	ScheduleVersion int64  // Defaults to 1. Increase to change Cron or TimeZone, including rollback.
	MaxAttempts     int    // Includes crashed claims. Set to 1 to disable retries.
	RetryDelay      time.Duration
	Timeout         time.Duration
	// Handler must honor cancellation. Return nil on success, Permanent(err)
	// to stop, or any other error to retry within the remaining budget.
	Handler func(context.Context, Task) error
}

// Task is a snapshot of a claimed run. Attempt increases on every claim.
// RunID is stable across retries and lease takeovers.
type Task struct {
	RunID, Name string
	ScheduledAt time.Time
	Attempt     int
	Payload     []byte
}

type definition struct {
	Job
	plan cron.Schedule
	zone *time.Location
}

// Scheduler owns no database connections beyond the supplied pool.
// Register all jobs before calling Start or Run. A Scheduler is single-use.
type Scheduler struct {
	db          *sql.DB
	dialect     Dialect
	cfg         Config
	mu          sync.RWMutex
	done        chan struct{}
	ready       chan struct{}
	stop, abort context.CancelFunc
	jobs        map[string]definition
}

// PostgreSQL's longest explicit index name is <prefix>_tl_schedules_due (63 bytes).
var prefixRE = regexp.MustCompile("^[a-z][a-z0-9_]{0,45}$")
var nameRE = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,119}$")

// New validates configuration without contacting the database.
func New(db *sql.DB, dialect Dialect, cfg Config) (*Scheduler, error) {
	if db == nil {
		return nil, errors.New("ticklease: nil database")
	}
	if dialect != MySQL && dialect != Postgres {
		return nil, fmt.Errorf("ticklease: unsupported dialect %q, use MySQL or Postgres", dialect)
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.Lease == 0 {
		cfg.Lease = 30 * time.Second
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 4
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = rand.Text()
	}
	switch {
	case cfg.TablePrefix != "" && !prefixRE.MatchString(cfg.TablePrefix):
		return nil, fmt.Errorf("ticklease: TablePrefix must be empty or match %s", prefixRE)
	case cfg.PollInterval < time.Millisecond:
		return nil, errors.New("ticklease: PollInterval must be at least 1ms")
	case cfg.Lease < 300*time.Millisecond:
		return nil, errors.New("ticklease: Lease must be at least 300ms")
	case cfg.Concurrency < 1 || cfg.Concurrency > 1024:
		return nil, errors.New("ticklease: Concurrency must be 1..1024")
	case len(cfg.WorkerID) > 128 || clean(cfg.WorkerID) != cfg.WorkerID:
		return nil, errors.New("ticklease: WorkerID must be valid UTF-8 without NUL, up to 128 bytes")
	}
	return &Scheduler{db: db, dialect: dialect, cfg: cfg, jobs: make(map[string]definition), ready: make(chan struct{}, 1)}, nil
}

// Register adds a handler locally. Names are lowercase ASCII and unique.
// Use a five-field cron or a descriptor such as @every 30s. TimeZone defaults
// to UTC. Replicas with older versions follow the newest stored schedule.
func (s *Scheduler) Register(j Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		return errors.New("ticklease: registration after start")
	}
	if !nameRE.MatchString(j.Name) {
		return fmt.Errorf("ticklease: Name must match %s", nameRE)
	}
	if j.Handler == nil {
		return fmt.Errorf("ticklease: missing Handler for %q", j.Name)
	}
	if _, ok := s.jobs[j.Name]; ok {
		return fmt.Errorf("ticklease: duplicate job %q", j.Name)
	}
	if j.MaxAttempts == 0 {
		j.MaxAttempts = 3
	}
	if j.Timeout == 0 {
		j.Timeout = 5 * time.Minute
	}
	if j.RetryDelay == 0 {
		j.RetryDelay = time.Second
	}
	switch {
	case j.MaxAttempts < 1 || j.MaxAttempts > 1_000_000:
		return fmt.Errorf("ticklease: MaxAttempts for %q must be 1..1000000", j.Name)
	case j.Timeout < time.Millisecond:
		return fmt.Errorf("ticklease: Timeout for %q must be at least 1ms", j.Name)
	case j.RetryDelay < time.Millisecond:
		return fmt.Errorf("ticklease: RetryDelay for %q must be at least 1ms", j.Name)
	}
	if j.ScheduleVersion < 0 {
		return errors.New("ticklease: ScheduleVersion cannot be negative")
	}
	if j.ScheduleVersion == 0 {
		j.ScheduleVersion = 1
	}
	if j.TimeZone == "" {
		j.TimeZone = "UTC"
	}
	if j.TimeZone == "Local" || len(j.TimeZone) > 128 {
		return errors.New("ticklease: use an explicit IANA time zone")
	}
	d := definition{Job: j}
	if j.Cron != "" {
		// All replicas must use the explicit job time zone.
		if clean(j.Cron) != j.Cron || strings.Contains(j.Cron, "TZ=") || len(j.Cron) > 240 || strings.TrimSpace(j.Cron) != j.Cron {
			return errors.New("ticklease: invalid cron, specify TimeZone separately")
		}
		if v, ok := strings.CutPrefix(j.Cron, "@every "); ok {
			interval, err := time.ParseDuration(v)
			if err != nil || interval < time.Second || interval%time.Second != 0 {
				return errors.New("ticklease: @every needs positive whole seconds")
			}
		}
	}
	if err := d.parseSchedule(); err != nil {
		return err
	}
	s.jobs[j.Name] = d
	return nil
}

func (d *definition) parseSchedule() error {
	loc, err := time.LoadLocation(d.TimeZone)
	if err != nil {
		return fmt.Errorf("ticklease: time zone: %w", err)
	}
	d.zone = loc
	if d.Cron != "" {
		d.plan, err = cron.ParseStandard(d.Cron)
		if err != nil {
			return fmt.Errorf("ticklease: cron for %q: %w", d.Name, err)
		}
		// Validate calendar feasibility offline. Startup chooses the real
		// first occurrence, from the database clock and the job's time zone.
		if d.plan.Next(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
			return fmt.Errorf("ticklease: cron for %q has no next occurrence", d.Name)
		}
	}
	return nil
}

func (d definition) next(after time.Time) time.Time { return d.plan.Next(after.In(d.zone)).UTC() }

// advance skips missed intervals without shifting the original @every phase.
func (d definition) advance(at int64, now time.Time) time.Time {
	if interval, ok := d.plan.(cron.ConstantDelaySchedule); ok {
		step := interval.Delay.Milliseconds()
		current := now.UnixMilli()
		return time.UnixMilli(current + step - (current-at)%step).UTC()
	}
	return d.next(now)
}

// Keep existing IDs for the default tables. Distinct namespaces must not
// collide when their handlers use RunID to deduplicate at a shared service.
func (s *Scheduler) runID(kind, name, key string) string {
	if s.cfg.TablePrefix != "" {
		kind = "ns\x00" + s.cfg.TablePrefix + "\x00" + kind
	}
	sum := sha256.Sum256([]byte(kind + "\x00" + name + "\x00" + key))
	return hex.EncodeToString(sum[:])
}

// Permanent marks an error as terminal even if more attempts are available.
// Passing nil returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

type permanent struct{ error }

func (e permanent) Unwrap() error { return e.error }

// Start validates the schema and initializes schedules before returning.
// ctx limits startup only. On success the caller must call Shutdown.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.done != nil {
		s.mu.Unlock()
		return errors.New("ticklease: scheduler already started")
	}
	if len(s.jobs) == 0 {
		s.mu.Unlock()
		return errors.New("ticklease: register a job before Start")
	}
	startup, cancel := context.WithCancel(ctx)
	defer cancel()
	base := context.WithoutCancel(ctx)
	poll, stop := context.WithCancel(base)
	tasks, abort := context.WithCancel(base)
	s.done = make(chan struct{})
	s.stop = func() { cancel(); stop() }
	s.abort = abort
	s.mu.Unlock()

	names, periodic, err := s.initialize(startup)
	if err != nil {
		stop()
		abort()
		close(s.done)
		return err
	}
	go func() {
		defer close(s.done)
		defer abort()
		s.loop(poll, tasks, names, periodic)
	}()
	return nil
}

func (s *Scheduler) initialize(ctx context.Context) ([]string, []string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := s.checkSchema(ctx); err != nil {
		return nil, nil, fmt.Errorf("ticklease: check database schema (run Migrate for a new installation): %w", err)
	}
	var names, periodic []string
	for name, d := range s.jobs {
		names = append(names, name)
		if d.plan != nil {
			periodic = append(periodic, name)
		}
	}
	slices.Sort(names)
	slices.Sort(periodic)
	if err := s.syncSchedules(ctx, periodic); err != nil {
		return nil, nil, err
	}
	return names, periodic, ctx.Err()
}

// Shutdown stops scheduling and waits for committed claims, including their
// heartbeats and final writes. If ctx expires it cancels handlers and returns
// ctx.Err(). Call Shutdown again to wait for those handlers to exit.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	s.mu.RLock()
	done, stop, abort := s.done, s.stop, s.abort
	s.mu.RUnlock()
	if done == nil {
		return nil
	}
	stop()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		abort()
		return ctx.Err()
	}
}

// Run starts a standalone scheduler. Canceling ctx allows 30 seconds for
// in-flight work to finish. Use Start and Shutdown for a custom grace period.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.Start(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		return s.Shutdown(drain)
	}
}

// Notifications are hints. A full channel already guarantees a pending check.
func (s *Scheduler) wake() {
	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (s *Scheduler) loop(ctx, tasks context.Context, names, periodic []string) {
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	// The dispatcher owns the count. A worker releases its slot only after
	// persisting the result. No worker waits for the dispatcher to exit.
	finished := make(chan struct{}, s.cfg.Concurrency)
	active := 0
	launch := func(c claim) {
		active++
		go func() {
			defer func() { finished <- struct{}{} }()
			s.execute(tasks, c)
		}()
	}
	poll, pending := true, true
	for ctx.Err() == nil {
		if poll {
			if len(periodic) > 0 {
				s.report(ctx, "schedule", s.fireDue(ctx, periodic))
			}
			s.report(ctx, "recover", s.recoverExpired(ctx, names))
			poll = false
		}
		if pending && active < s.cfg.Concurrency {
			pending = s.dispatch(ctx, names, s.cfg.Concurrency-active, launch)
			// Yield between full pages so a busy queue cannot stall maintenance.
			if pending && active < s.cfg.Concurrency {
				s.wake()
			}
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
			poll, pending = true, true
		case <-s.ready:
			pending = true
		case <-finished:
			active--
		}
	}
	for range active {
		<-finished
	}
}

func (s *Scheduler) report(ctx context.Context, op string, err error) {
	if err != nil && ctx.Err() == nil {
		s.cfg.Logger.ErrorContext(ctx, "ticklease: "+op, "worker", s.cfg.WorkerID, "error", err)
	}
}
