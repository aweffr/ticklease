// Package driver is the private boundary shared by ticklease and its pgx adapter.
package driver

import (
	"context"
	"database/sql"
)

type Database struct {
	Pool        *sql.DB
	Dialect     string
	Listen      func(ctx context.Context, ready, probe string) (Listener, error)
	ConfigError error
	OwnsWrapper bool
}

// Close releases only the database/sql wrapper created for a pgxpool.
// Caller-provided pools are never closed.
func (d Database) Close() error {
	if d.OwnsWrapper {
		return d.Pool.Close()
	}
	return nil
}

type Listener interface {
	Wait(context.Context) (channel, payload string, err error)
	Close()
}

type Row interface{ Scan(...any) error }

// Tx exposes only the two operations used by EnqueueTx.
type Tx interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	Row(context.Context, string, ...any) Row
}
