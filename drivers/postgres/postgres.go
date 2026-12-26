// Package postgres adapts pgx pools and database/sql to ticklease.
package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"github.com/aweffr/ticklease"
	bridge "github.com/aweffr/ticklease/internal/driver"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// Option configures the dedicated LISTEN session.
type Option func(*options)
type options struct{ dsn string }

// WithListenerDSN selects a direct or session-pooled path to the same database.
func WithListenerDSN(dsn string) Option { return func(o *options) { o.dsn = dsn } }

// New wraps pool without reserving a business connection. Defer Close on the
// returned adapter to release the database/sql wrapper, not the caller's pool.
func New(pool *pgxpool.Pool, opts ...Option) ticklease.Database {
	if pool == nil {
		return ticklease.Database{ConfigError: errors.New("postgres: nil pool")}
	}
	d := adapt(stdlib.OpenDBFromPool(pool), pool.Config().ConnConfig, opts)
	d.OwnsWrapper = true
	return d
}

// NewSQL uses db for business SQL. WithListenerDSN is required unless
// notifications are disabled. The caller retains ownership of db.
func NewSQL(db *sql.DB, opts ...Option) ticklease.Database { return adapt(db, nil, opts) }

func adapt(db *sql.DB, cfg *pgx.ConnConfig, opts []Option) ticklease.Database {
	d := ticklease.Database{Pool: db, Dialect: "postgres"}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if o.dsn != "" {
		var err error
		cfg, err = pgx.ParseConfig(o.dsn)
		if err != nil {
			d.ConfigError = errors.New("postgres: invalid listener DSN")
			return d
		}
	}
	if cfg != nil {
		d.Listen = func(ctx context.Context, ready, probe string) (bridge.Listener, error) {
			conn, err := pgx.ConnectConfig(ctx, cfg.Copy())
			if err != nil {
				return nil, err
			}
			l := listener{conn}
			for _, ch := range []string{ready, probe} {
				if _, err = conn.Exec(ctx, "LISTEN "+pgx.Identifier{ch}.Sanitize()); err != nil {
					l.Close()
					return nil, err
				}
			}
			return l, nil
		}
	}
	return d
}

type listener struct{ conn *pgx.Conn }

func (l listener) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_ = l.conn.Close(ctx)
}

func (l listener) Wait(ctx context.Context) (string, string, error) {
	n, err := l.conn.WaitForNotification(ctx)
	if err != nil {
		return "", "", err
	}
	return n.Channel, n.Payload, nil
}

// Tx adapts a native pgx transaction. Only its caller can commit or roll back.
func Tx(tx pgx.Tx) ticklease.Tx {
	if tx == nil {
		return nil
	}
	return nativeTx{tx}
}

type nativeTx struct{ tx pgx.Tx }

func (t nativeTx) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	tag, err := t.tx.Exec(ctx, q, args...)
	return driver.RowsAffected(tag.RowsAffected()), err
}

func (t nativeTx) Row(ctx context.Context, q string, args ...any) bridge.Row {
	return t.tx.QueryRow(ctx, q, args...)
}
