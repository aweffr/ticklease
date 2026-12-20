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
	PollInterval time.Duration
	Lease        time.Duration
	Concurrency  int
	WorkerID     string
	Logger       *slog.Logger
}

// Job defines one registered handler. Cron is optional. MaxAttempts includes
// the initial claim and defaults to three. RetryDelay defaults to one second.
// Timeout limits each attempt separately and defaults to five minutes.
type Job struct {
	Name        string
	Cron        string
	TimeZone    string
	MaxAttempts int
	RetryDelay  time.Duration
	Timeout     time.Duration
	Handler     func(context.Context, Task) error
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
// Register all jobs before calling Run. A Scheduler is single-use.
type Scheduler struct {
	db      *sql.DB
	dialect Dialect
	cfg     Config
	mu      sync.RWMutex
	started bool
	jobs    map[string]definition
}

var nameRE = regexp.MustCompile("^[a-z0-9][a-z0-9._-]{0,119}$")

// New validates configuration without contacting the database.
func New(db *sql.DB, dialect Dialect, cfg Config) (*Scheduler, error) {
	if db == nil || (dialect != MySQL && dialect != Postgres) {
		return nil, errors.New("ticklease: expected a database and MySQL or Postgres dialect")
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
	if cfg.PollInterval < time.Millisecond || cfg.Lease < 300*time.Millisecond || cfg.Concurrency < 1 || cfg.Concurrency > 1024 || len(cfg.WorkerID) > 128 || clean(cfg.WorkerID) != cfg.WorkerID {
		return nil, errors.New("ticklease: invalid poll interval, lease, concurrency or worker ID")
	}
	return &Scheduler{db: db, dialect: dialect, cfg: cfg, jobs: make(map[string]definition)}, nil
}

// Register adds a handler locally. Names are lowercase ASCII and unique.
// Use a five-field cron or a descriptor such as @every 30s. TimeZone defaults
// to UTC. The same name must have the same cron and time zone across replicas.
func (s *Scheduler) Register(j Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return errors.New("ticklease: registration after Run")
	}
	if !nameRE.MatchString(j.Name) || j.Handler == nil {
		return errors.New("ticklease: invalid job name or missing handler")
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
	if j.MaxAttempts < 1 || j.MaxAttempts > 1_000_000 || j.Timeout < time.Millisecond || j.RetryDelay < time.Millisecond {
		return fmt.Errorf("ticklease: invalid attempt policy for %q", j.Name)
	}
	if j.TimeZone == "" {
		j.TimeZone = "UTC"
	}
	if j.TimeZone == "Local" || len(j.TimeZone) > 128 {
		return errors.New("ticklease: use an explicit IANA time zone")
	}
	loc, err := time.LoadLocation(j.TimeZone)
	if err != nil {
		return fmt.Errorf("ticklease: time zone: %w", err)
	}
	d := definition{Job: j, zone: loc}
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
		d.plan, err = cron.ParseStandard(j.Cron)
		if err != nil {
			return fmt.Errorf("ticklease: cron for %q: %w", j.Name, err)
		}
		if d.next(time.Now()).IsZero() {
			return fmt.Errorf("ticklease: cron for %q has no next occurrence", j.Name)
		}
	}
	s.jobs[j.Name] = d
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

func runID(kind, name, key string) string {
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

// Run initializes missing schedules, polls immediately, then blocks until
// cancellation. Cancellation stops new claims, cancels handlers and waits for
// them to return. Handlers must honor their context. Transient poll failures
// are logged and retried on a later poll.
func (s *Scheduler) Run(ctx context.Context) error {
	s.mu.Lock()
	if s.started || len(s.jobs) == 0 {
		s.mu.Unlock()
		return errors.New("ticklease: Run requires a fresh scheduler with registered jobs")
	}
	s.started = true
	s.mu.Unlock()
	if ctx.Err() != nil {
		return nil
	}
	if err := s.checkSchema(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("ticklease: check database schema (run Migrate for a new installation): %w", err)
	}
	var names, periodic []string
	for name, d := range s.jobs {
		names = append(names, name)
		if d.plan != nil {
			if err := s.ensureSchedule(ctx, d); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return fmt.Errorf("ticklease: initialize %s: %w", name, err)
			}
			periodic = append(periodic, name)
		}
	}
	slices.Sort(names)
	slices.Sort(periodic)
	slots := make(chan struct{}, s.cfg.Concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(s.cfg.PollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		if len(periodic) > 0 {
			s.report(ctx, "schedule", s.fireDue(ctx, periodic))
		}
		s.report(ctx, "dispatch", s.dispatch(ctx, names, slots, &wg))
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
	return nil
}

func (s *Scheduler) report(ctx context.Context, op string, err error) {
	if err != nil && ctx.Err() == nil {
		s.cfg.Logger.ErrorContext(ctx, "ticklease: "+op, "worker", s.cfg.WorkerID, "error", err)
	}
}
