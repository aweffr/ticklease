package ticklease

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type brokenError struct{ message string }

func (e *brokenError) Error() string { return e.message }
func (*brokenError) Unwrap() error   { panic("broken unwrap") }

func TestHandlerErrorBoundary(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{(*brokenError)(nil), "pending"},
		{&brokenError{"bad unwrap"}, "pending"},
		{fmt.Errorf("wrapped: %w", Permanent(errors.New("invalid"))), "failed"},
	} {
		got := invoke(t.Context(), func(context.Context, Task) error { return tc.err }, Task{})
		o := (candidate{attempt: 1, runPolicy: runPolicy{maxAttempts: 2}}).outcome(got, 100)
		if got.status != StatusFailed || o.status != tc.want || got.message == "" {
			t.Fatalf("unexpected outcome: %+v", o)
		}
		if tc.want == "pending" && !strings.HasPrefix(got.message, "handler panic:") {
			t.Fatalf("panic was not recorded: %v", got)
		}
	}
}

// Make renewal wait for its deadline, as with an exhausted connection pool.
type waitingConnector struct{}

func (waitingConnector) Driver() driver.Driver { return nil }
func (waitingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestDelayedClaimCancelsAtOriginalExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := sql.OpenDB(waitingConnector{})
		defer db.Close()
		s, err := New(db, MySQL, Config{Lease: 300 * time.Millisecond, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		c := claim{until: time.Now().Add(10 * time.Millisecond)}
		go s.heartbeat(ctx, c, cancel)
		time.Sleep(11 * time.Millisecond)
		synctest.Wait()
		if !errors.Is(context.Cause(ctx), errLost) {
			t.Fatal("handler still active after delayed claim lost its lease")
		}
	})
}
