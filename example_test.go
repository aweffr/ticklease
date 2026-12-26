package ticklease_test

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/aweffr/ticklease"
)

// Run this in each replica after a deployment has called Scheduler.Migrate.
// The application registers the driver with import _ "github.com/go-sql-driver/mysql".
func ExampleScheduler_Run() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, err := sql.Open("mysql", os.Getenv("MYSQL_DSN"))
	if err != nil {
		slog.Error("open database", "error", err)
		return
	}
	defer db.Close()

	s, err := ticklease.New(ticklease.MySQL(db), ticklease.Config{PollInterval: 500 * time.Millisecond})
	if err != nil {
		slog.Error("configure scheduler", "error", err)
		return
	}
	err = s.Register(ticklease.Job{
		Name: "database.check", Cron: "*/5 * * * *",
		MaxAttempts: 3, RetryDelay: 10 * time.Second,
		Handler: func(ctx context.Context, task ticklease.Task) error {
			slog.InfoContext(ctx, "checking database", "run", task.RunID, "attempt", task.Attempt)
			return db.PingContext(ctx)
		},
	})
	if err != nil {
		slog.Error("register job", "error", err)
		return
	}
	if err := s.Run(ctx); err != nil { // Blocks until cancellation or startup failure.
		slog.Error("run scheduler", "error", err)
	}
}

// The producer and workers share the same MySQL database and job definition.
// Register the driver with import _ "github.com/go-sql-driver/mysql".
// Migrate the scheduler tables and orders(id VARCHAR(64) PRIMARY KEY, status VARCHAR(16)) first.
func ExampleScheduler_EnqueueTx() {
	db, err := sql.Open("mysql", os.Getenv("MYSQL_DSN"))
	if err != nil {
		slog.Error("open database", "error", err)
		return
	}
	defer db.Close()
	s, err := ticklease.New(ticklease.MySQL(db), ticklease.Config{})
	if err != nil {
		slog.Error("configure scheduler", "error", err)
		return
	}
	err = s.Register(ticklease.Job{
		Name: "order.expire",
		Handler: func(ctx context.Context, task ticklease.Task) error {
			// Repeated attempts leave paid and already expired orders alone.
			_, err := db.ExecContext(ctx, `UPDATE orders SET status='expired' WHERE id=? AND status='pending'`, string(task.Payload))
			return err
		},
	})
	if err != nil {
		slog.Error("register job", "error", err)
		return
	}

	createOrder := func(ctx context.Context, id string, expiresAt time.Time) (string, error) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return "", err
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `INSERT INTO orders(id,status) VALUES (?,'pending')`, id); err != nil {
			return "", err
		}
		// Each order has one expiry job keyed by its ID.
		runID, err := s.EnqueueTx(ctx, ticklease.SQLTx(tx), ticklease.Request{Job: "order.expire", Key: id, At: expiresAt, Payload: []byte(id)})
		if err != nil {
			return "", err
		}
		if err := tx.Commit(); err != nil {
			return "", err
		}
		return runID, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now, err := s.Now(ctx) // Read from the database before opening the transaction.
	if err != nil {
		slog.Error("read database time", "error", err)
		return
	}
	expiresAt := now.Add(30 * time.Minute) // Keep this value across retries.
	runID, err := createOrder(ctx, "order-42", expiresAt)
	if err != nil {
		slog.Error("create order", "error", err)
		return
	}
	slog.Info("order created", "expiry_run", runID)
}
