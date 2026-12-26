package ticklease

import (
	"context"
	"fmt"
	"strings"
)

type column struct{ name, definition string }
type index struct{ name, columns string }
type table struct {
	name    string
	columns []column
	key     string
	indexes []index
}

// Creation and startup validation use the same column list.
func schema() []table {
	return []table{
		{
			name: "tl_schedules",
			columns: []column{
				{"name", "VARCHAR(120)"},
				{"spec", "VARCHAR(240) NOT NULL"},
				{"zone_name", "VARCHAR(128) NOT NULL"},
				{"schedule_version", "BIGINT NOT NULL"},
				{"next_ms", "BIGINT NOT NULL"},
				{"max_late_ms", "BIGINT NOT NULL DEFAULT 0"},
				{"active_run", "VARCHAR(64) NOT NULL"},
			},
			key:     "name",
			indexes: []index{{"tl_schedules_due", "next_ms, name"}},
		},
		{
			name: "tl_runs",
			columns: []column{
				{"id", "VARCHAR(64)"},
				{"name", "VARCHAR(120) NOT NULL"},
				{"scheduled_ms", "BIGINT NOT NULL"},
				{"is_cron", "INTEGER NOT NULL"},
				{"payload", "TEXT NOT NULL"},
				{"status", "VARCHAR(16) NOT NULL"},
				{"available_ms", "BIGINT NOT NULL"},
				{"attempt", "INTEGER NOT NULL"},
				{"max_attempts", "INTEGER NOT NULL"},
				{"retry_ms", "BIGINT NOT NULL"},
				{"timeout_ms", "BIGINT NOT NULL"},
				{"worker_id", "VARCHAR(128) NOT NULL"},
				{"last_error", "TEXT NOT NULL"},
				{"finished_ms", "BIGINT NOT NULL"},
			},
			key: "id",
			indexes: []index{
				{"tl_runs_due", "status, available_ms, id"},
				{"tl_runs_history", "name, scheduled_ms, id"},
			},
		},
		{
			name: "tl_attempts",
			columns: []column{
				{"run_id", "VARCHAR(64) NOT NULL"},
				{"num", "INTEGER NOT NULL"},
				{"worker_id", "VARCHAR(128) NOT NULL"},
				{"status", "VARCHAR(16) NOT NULL"},
				{"error_text", "TEXT NOT NULL"},
				{"started_ms", "BIGINT NOT NULL"},
				{"finished_ms", "BIGINT NOT NULL"},
			},
			key: "run_id, num",
		},
	}
}

// Migrate creates missing tables and indexes and upgrades the schedule cursor.
// Run it as a deployment step before starting replicas. It never drops data.
func (s *Scheduler) Migrate(ctx context.Context) error {
	for _, t := range schema() {
		var parts []string
		for _, c := range t.columns {
			parts = append(parts, c.name+" "+c.definition)
		}
		parts = append(parts, "PRIMARY KEY ("+t.key+")")
		var options string
		if s.db.dialect == mysql {
			for _, idx := range t.indexes {
				parts = append(parts, "INDEX "+idx.name+" ("+idx.columns+")")
			}
			options = " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin"
		}
		ddl := "CREATE TABLE IF NOT EXISTS " + t.name + " (" + strings.Join(parts, ", ") + ")" + options
		if _, err := s.db.exec(ctx, ddl); err != nil {
			return fmt.Errorf("ticklease: create %s: %w", t.name, err)
		}
		if t.name == "tl_schedules" {
			// Avoid SELECT * here: pgx caches result shapes across repeated migrations.
			query := `SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema=DATABASE() AND table_name='tl_schedules' AND column_name='max_late_ms'`
			if s.db.dialect == postgres {
				query = `SELECT COUNT(*) FROM pg_catalog.pg_attribute
 WHERE attrelid='tl_schedules'::regclass AND attname='max_late_ms' AND NOT attisdropped`
			}
			var found int
			if err := s.db.row(ctx, query).Scan(&found); err != nil {
				return err
			}
			if found == 0 {
				if _, err := s.db.exec(ctx, "ALTER TABLE tl_schedules ADD COLUMN max_late_ms BIGINT NOT NULL DEFAULT 0"); err != nil {
					return fmt.Errorf("ticklease: add max_late_ms: %w", err)
				}
			}
		}
		if s.db.dialect == postgres {
			for _, idx := range t.indexes {
				ddl := "CREATE INDEX IF NOT EXISTS " + idx.name + " ON " + t.name + " (" + idx.columns + ")"
				if _, err := s.db.exec(ctx, ddl); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (s *Scheduler) checkSchema(ctx context.Context) error {
	var names, columns []string
	for _, t := range schema() {
		names = append(names, t.name)
		for _, c := range t.columns {
			columns = append(columns, t.name+"."+c.name)
		}
	}
	// Check all three tables in one round trip without fetching rows.
	query := "SELECT " + strings.Join(columns, ",") + " FROM " + strings.Join(names, " CROSS JOIN ") + " WHERE 1=0"
	rows, err := s.db.query(ctx, query)
	if err != nil {
		return err
	}
	return rows.Close()
}
