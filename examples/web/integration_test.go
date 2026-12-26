package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
	pg "github.com/aweffr/ticklease/drivers/postgres"
	"github.com/jmoiron/sqlx"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestWeb(t *testing.T) {
	for _, b := range []struct {
		driver, env string
	}{
		{"mysql", "MYSQL_DSN"}, {"pgx", "POSTGRES_DSN"},
	} {
		t.Run(b.driver, func(t *testing.T) {
			dsn := os.Getenv(b.env)
			if dsn == "" {
				t.Skip("set " + b.env + " to run")
			}
			db, err := sql.Open(b.driver, dsn)
			must(t, err)
			defer db.Close()
			prefix := "web_" + strings.ToLower(rand.Text())
			cfg := tl.Config{TablePrefix: prefix, PollInterval: 25 * time.Millisecond}
			newScheduler := func(t *testing.T) *tl.Scheduler {
				source := tl.MySQL(db)
				if b.driver == "pgx" {
					source = pg.NewSQL(db, pg.WithListenerDSN(dsn))
				}
				s, err := tl.New(source, cfg)
				must(t, err)
				return s
			}
			s := newScheduler(t)
			must(t, s.Migrate(t.Context()))
			defer db.Exec(fmt.Sprintf("DROP TABLE %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", prefix))
			for _, router := range []string{"chi", "gin"} {
				t.Run(router, func(t *testing.T) { exerciseHTTP(t, router, newScheduler(t), db) })
			}
			t.Run("transactions", func(t *testing.T) {
				must(t, s.Register(tl.Job{Name: jobName, Handler: func(context.Context, tl.Task) error { return nil }}))
				var driver gorm.Dialector = mysql.New(mysql.Config{Conn: db})
				if b.driver == "pgx" {
					driver = postgres.New(postgres.Config{Conn: db})
				}
				orm, err := gorm.Open(driver, &gorm.Config{})
				must(t, err)
				exerciseTransactions(t, s, sqlx.NewDb(db, b.driver), orm)
			})
			t.Run("startup", func(t *testing.T) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				must(t, err)
				defer ln.Close()
				port := ln.Addr().(*net.TCPAddr).Port
				for i, spec := range []string{"@every 1h", "@every 2h"} {
					s := newScheduler(t)
					must(t, s.Register(tl.Job{Name: jobName, Cron: spec, Handler: func(context.Context, tl.Task) error { return nil }}))
					err = serve(t.Context(), slog.Default(), s, port, "chi")
					var bind *net.OpError
					if i == 0 && !errors.As(err, &bind) {
						t.Fatalf("expected listen failure, got %v", err)
					}
					if i == 1 && !errors.Is(err, tl.ErrScheduleConflict) {
						t.Fatalf("expected conflict before listen, got %v", err)
					}
					must(t, s.Shutdown(t.Context()))
				}
			})
		})
	}
}

func exerciseHTTP(t *testing.T, router string, s *tl.Scheduler, db *sql.DB) {
	var calls atomic.Int32
	gate := make(chan struct{})
	must(t, s.Register(tl.Job{Name: jobName, Handler: func(ctx context.Context, task tl.Task) error {
		calls.Add(1)
		select {
		case <-gate:
			return ctx.Err()
		case <-ctx.Done():
			return ctx.Err()
		}
	}}))
	// Hold the only connection until Start is blocked in schema validation.
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	db.SetMaxOpenConns(1)
	defer db.SetMaxOpenConns(0)
	conn, err := db.Conn(ctx)
	must(t, err)
	defer conn.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	addr := ln.Addr().(*net.TCPAddr)
	must(t, ln.Close())
	waits := db.Stats().WaitCount
	done := make(chan error, 1)
	go func() { done <- serve(ctx, slog.Default(), s, addr.Port, router) }()
	for db.Stats().WaitCount == waits {
		select {
		case err := <-done:
			t.Fatal("premature startup exit", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if c, err := net.DialTimeout("tcp", addr.String(), time.Second); err == nil {
		c.Close()
		t.Fatal("listener opened before scheduler initialization")
	}
	must(t, conn.Close())
	db.SetMaxOpenConns(0)
	base := "http://" + addr.String()
	client := &http.Client{Transport: &http.Transport{MaxConnsPerHost: 1}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	for {
		res, err := client.Get(base + "/runs")
		if err == nil {
			res.Body.Close()
			if res.StatusCode != http.StatusOK {
				t.Fatal(res.Status)
			}
			break
		}
		select {
		case err := <-done:
			t.Fatal("startup failed", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	call := func(method, path, body string, status int) entry {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, strings.NewReader(body))
		must(t, err)
		req.Header.Set("Idempotency-Key", router)
		res, err := client.Do(req)
		must(t, err)
		defer res.Body.Close()
		if res.StatusCode != status {
			t.Fatalf("%s %s: got %d, want %d", method, path, res.StatusCode, status)
		}
		var result entry
		if status < 400 {
			must(t, json.NewDecoder(res.Body).Decode(&result))
		}
		return result
	}
	payload := strings.Repeat("x", tl.MaxPayloadBytes)
	call("POST", "/runs", payload+"x", 400)
	id := call("POST", "/runs", payload, 202).ID
	if id == "" || call("POST", "/runs", payload, 202).ID != id {
		t.Fatal("failed replay")
	}
	call("POST", "/runs", "two", 409)
	call("GET", "/runs/unknown", "", 404)
	close(gate)
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		run := call("GET", "/runs/"+id, "", 200)
		if run.Status == tl.StatusSucceeded && run.ID == id && calls.Load() == 1 {
			// Release the test client's sockets before timing the server drain.
			client.CloseIdleConnections()
			cancel()
			select {
			case err := <-done:
				must(t, err)
			case <-time.After(3 * time.Second):
				t.Fatal("server did not stop")
			}
			return
		}
	}
	t.Fatalf("expected one successful invocation, got %d calls", calls.Load())
}

// Both adapters must use the transaction already holding the business writes.
func exerciseTransactions(t *testing.T, s *tl.Scheduler, x *sqlx.DB, orm *gorm.DB) {
	ctx := t.Context()
	req := tl.Request{Job: jobName, Key: "order-7"}
	tx, err := x.BeginTxx(ctx, nil)
	must(t, err)
	defer tx.Rollback()
	id, err := s.EnqueueTx(ctx, tl.SQLTx(tx.Tx), req)
	must(t, err)
	must(t, tx.Rollback())
	if _, err := s.GetRun(ctx, id); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("rollback left a job", err)
	}
	err = orm.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		raw, ok := tx.Statement.ConnPool.(*sql.Tx)
		if !ok {
			return errors.New("expected database/sql transaction")
		}
		_, err := s.EnqueueTx(ctx, tl.SQLTx(raw), req)
		return err
	})
	must(t, err)
	_, err = s.GetRun(ctx, id)
	must(t, err)
}
