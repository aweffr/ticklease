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
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	tl "github.com/aweffr/ticklease"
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
		dialect     tl.Dialect
	}{
		{"mysql", "MYSQL_DSN", tl.MySQL}, {"pgx", "POSTGRES_DSN", tl.Postgres},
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
				s, err := tl.New(db, b.dialect, cfg)
				must(t, err)
				return s
			}
			s := newScheduler(t)
			must(t, s.Migrate(t.Context()))
			defer db.Exec(fmt.Sprintf("DROP TABLE %[1]s_tl_attempts, %[1]s_tl_runs, %[1]s_tl_schedules", prefix))
			for _, router := range []string{"chi", "gin"} {
				t.Run(router, func(t *testing.T) { exerciseHTTP(t, router, newScheduler(t)) })
			}
			t.Run("transactions", func(t *testing.T) {
				must(t, s.Register(tl.Job{Name: jobName, Handler: func(context.Context, tl.Task) error { return nil }}))
				var driver gorm.Dialector = mysql.New(mysql.Config{Conn: db})
				if b.dialect == tl.Postgres {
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
					if i == 1 && (err == nil || !strings.Contains(err.Error(), "schedule conflict")) {
						t.Fatalf("expected conflict before listen, got %v", err)
					}
					must(t, s.Shutdown(t.Context()))
				}
			})
		})
	}
}

func exerciseHTTP(t *testing.T, router string, s *tl.Scheduler) {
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
	h, err := routes(router, s)
	must(t, err)
	must(t, s.Start(t.Context()))
	defer func() {
		drain, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Shutdown(drain); err != nil {
			t.Error(err)
		}
	}()
	srv := httptest.NewServer(h)
	defer srv.Close()
	call := func(method, path, body string, status int) entry {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
		must(t, err)
		req.Header.Set("Idempotency-Key", router)
		res, err := srv.Client().Do(req)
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
	id := call("POST", "/runs", "one", 202).ID
	if id == "" || call("POST", "/runs", "one", 202).ID != id {
		t.Fatal("failed replay")
	}
	call("POST", "/runs", "two", 409)
	call("GET", "/runs/unknown", "", 404)
	close(gate)
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		run := call("GET", "/runs/"+id, "", 200)
		if run.Status == tl.StatusSucceeded && run.ID == id && calls.Load() == 1 {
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
	id, err := s.EnqueueTx(ctx, tx.Tx, req)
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
		_, err := s.EnqueueTx(ctx, raw, req)
		return err
	})
	must(t, err)
	_, err = s.GetRun(ctx, id)
	must(t, err)
}
