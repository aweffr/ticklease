package postgres_test

import (
	"database/sql"
	"strings"
	"testing"

	tl "github.com/aweffr/ticklease"
	"github.com/aweffr/ticklease/drivers/postgres"
)

func TestConfiguration(t *testing.T) {
	db := new(sql.DB)
	for _, source := range []tl.Database{
		postgres.New(nil), postgres.NewSQL(db), postgres.NewSQL(db, postgres.WithListenerDSN("postgres://user:secret@host:invalid/db")),
	} {
		_, err := tl.New(source, tl.Config{})
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unexpected error %v", err)
		}
	}
	if _, err := tl.New(postgres.NewSQL(db), tl.Config{DisableNotify: true}); err != nil {
		t.Fatal(err)
	}
}
