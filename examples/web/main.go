// Command web runs an embedded scheduler and serves an HTTP job API.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aweffr/ticklease"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const jobName = "example.db-check"

func main() {
	migrate := flag.Bool("migrate", false, "create scheduler tables and exit")
	port := flag.Int("port", 8080, "loopback HTTP port")
	router := flag.String("router", "chi", "HTTP router: chi or gin")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, logger, *migrate, *port, *router); err != nil {
		logger.Error("application stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, migrate bool, port int, router string) error {
	my, pg := os.Getenv("MYSQL_DSN"), os.Getenv("POSTGRES_DSN")
	if (my == "") == (pg == "") {
		return errors.New("set exactly one of MYSQL_DSN and POSTGRES_DSN")
	}
	driver, dsn, dialect := "mysql", my, ticklease.MySQL
	if pg != "" {
		driver, dsn, dialect = "pgx", pg, ticklease.Postgres
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer db.Close()
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := db.PingContext(startup); err != nil {
		return errors.New("database unavailable, check the DSN and connectivity")
	}

	s, err := ticklease.New(db, dialect, ticklease.Config{
		PollInterval: time.Second, Lease: 30 * time.Second,
		Concurrency: 2, Logger: logger,
	})
	if err != nil {
		return err
	}
	if migrate {
		return s.Migrate(startup)
	}

	if err := s.Register(ticklease.Job{
		Name: jobName, Cron: "@every 10s", TimeZone: "UTC",
		MaxAttempts: 3, RetryDelay: time.Second, Timeout: 3 * time.Second,
		Handler: func(ctx context.Context, task ticklease.Task) error {
			// Read-only, so a repeat after a crash is harmless.
			logger.InfoContext(ctx, "checking database", "run", task.RunID, "attempt", task.Attempt)
			return db.PingContext(ctx)
		},
	}); err != nil {
		return err
	}

	cancel()
	return serve(ctx, logger, s, port, router)
}

func serve(ctx context.Context, logger *slog.Logger, s *ticklease.Scheduler, port int, router string) error {
	handler, err := routes(router, s)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := s.Start(startup); err != nil {
		return err
	}
	cancel()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		drain, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		return errors.Join(err, s.Shutdown(drain))
	}
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
		IdleTimeout: time.Minute,
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	web := make(chan error, 1)

	go func() {
		defer stop()
		logger.Info("serving jobs", "url", "http://"+ln.Addr().String()+"/runs")
		web <- srv.Serve(ln)
	}()
	<-ctx.Done()
	drain, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	jobs := make(chan error, 1)
	go func() { jobs <- s.Shutdown(drain) }()
	shutdownErr := srv.Shutdown(drain)
	if shutdownErr != nil {
		_ = srv.Close()
	}
	httpErr := <-web
	if errors.Is(httpErr, http.ErrServerClosed) {
		httpErr = nil
	}
	return errors.Join(<-jobs, httpErr, shutdownErr)
}

// Expose only the fields needed here. Production handlers may put private
// information in payloads or error messages.
type entry struct {
	ID          string    `json:"id"`
	ScheduledAt time.Time `json:"scheduled_at"`
	Status      string    `json:"status"`
	Attempt     int       `json:"attempt"`
	MaxAttempts int       `json:"max_attempts"`
}

func summary(run ticklease.Run) entry {
	return entry{run.ID, run.ScheduledAt, run.Status, run.Attempt, run.MaxAttempts}
}

func history(list func(context.Context, string, int) ([]ticklease.Run, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		runs, err := list(ctx, jobName, 20)
		if err != nil {
			http.Error(w, "history unavailable", http.StatusServiceUnavailable)
			return
		}
		out := make([]entry, 0, len(runs))
		for _, run := range runs {
			out = append(out, summary(run))
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(out)
	}
}
