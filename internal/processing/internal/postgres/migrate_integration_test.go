package postgres_test

import (
	"context"
	"errors"
	"testing"

	"github.com/golang-migrate/migrate/v4"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres/postgrestest"
)

func openPool(t *testing.T, params postgres.Params) *postgres.DB {
	t.Helper()

	db, err := postgres.Open(context.Background(), params)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(db.Close)

	return db
}

func publicTables(t *testing.T, db *postgres.DB) map[string]bool {
	t.Helper()

	rows, err := db.Pool().Query(context.Background(), `select table_name from information_schema.tables where table_schema = 'public'`)
	if err != nil {
		t.Fatalf("list tables: %v", err)
	}
	defer rows.Close()

	tables := map[string]bool{}

	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatalf("scan table name: %v", err)
		}

		tables[name] = true
	}

	return tables
}

func assertTables(t *testing.T, db *postgres.DB, want, absent []string) {
	t.Helper()

	tables := publicTables(t, db)
	for _, name := range want {
		if !tables[name] {
			t.Fatalf("expected table %s, got %v", name, tables)
		}
	}

	for _, name := range absent {
		if tables[name] {
			t.Fatalf("did not expect table %s, got %v", name, tables)
		}
	}
}

func assertProcessedAtIndex(t *testing.T, db *postgres.DB, want bool) {
	t.Helper()

	var exists bool

	err := db.Pool().QueryRow(context.Background(),
		`select exists (select 1 from pg_indexes where schemaname = 'public' and tablename = 'candles' and indexname = 'candles_processed_at_idx')`,
	).Scan(&exists)
	if err != nil {
		t.Fatalf("read pg_indexes: %v", err)
	}

	if exists != want {
		t.Fatalf("expected candles_processed_at_idx present=%v, got %v", want, exists)
	}
}

func TestMigrateCreatesSchemaOnEmptyDatabase(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)

	if err := postgres.Migrate(params); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	db := openPool(t, params)
	assertTables(t, db, []string{"candles", "recommendations", "strategy_state", "schema_migrations"}, nil)

	var (
		version int
		dirty   bool
	)
	if err := db.Pool().QueryRow(context.Background(), `select version, dirty from schema_migrations`).Scan(&version, &dirty); err != nil {
		t.Fatalf("read schema_migrations: %v", err)
	}

	if version != 4 || dirty {
		t.Fatalf("expected version 4 and dirty=false, got version %d dirty %v", version, dirty)
	}

	assertProcessedAtIndex(t, db, true)
}

func TestMigrateIsIdempotent(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)

	for run := 1; run <= 3; run++ {
		if err := postgres.Migrate(params); err != nil {
			t.Fatalf("migrate run %d: %v", run, err)
		}
	}

	migrator, err := postgres.NewMigrator(params)
	if err != nil {
		t.Fatalf("new migrator: %v", err)
	}
	defer func() { _ = migrator.Close() }()

	version, err := migrator.Version()
	if err != nil || version.Version != 4 || version.Dirty {
		t.Fatalf("expected clean version 4, got %+v err=%v", version, err)
	}
}

func TestMigrateUpDownUpCycle(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)
	db := openPool(t, params)
	tables := []string{"candles", "recommendations", "strategy_state"}

	migrator, err := postgres.NewMigrator(params)
	if err != nil {
		t.Fatalf("new migrator: %v", err)
	}

	if err := migrator.Up(); err != nil {
		t.Fatalf("first up: %v", err)
	}

	assertTables(t, db, tables, nil)
	assertProcessedAtIndex(t, db, true)

	if err := migrator.Down(); err != nil {
		t.Fatalf("down: %v", err)
	}

	assertTables(t, db, nil, tables)
	assertProcessedAtIndex(t, db, false)

	if err := migrator.Close(); err != nil {
		t.Fatalf("close after down: %v", err)
	}

	if err := postgres.Migrate(params); err != nil {
		t.Fatalf("second up: %v", err)
	}

	assertTables(t, db, tables, nil)
	assertProcessedAtIndex(t, db, true)
}

func TestSchemaRejectsRecommendationWithoutCandle(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)

	_, err := database.DB.Pool().Exec(context.Background(), `
insert into recommendations (recommendation_id, event_id, source_event_id, run_id, ticker, sequence_number,
    signal, confidence, suggested_quantity, data_quality, reason, envelope)
values ('rec-1', 'evt-1', 'missing-candle', 'run-1', 'SBER', 1, 'HOLD', 0, 0, 'OK', 'r', '{}')`)
	if err == nil {
		t.Fatalf("expected the foreign key to reject a recommendation without a candle")
	}
}

func TestSchemaRejectsUnknownDispositionAndSignal(t *testing.T) {
	t.Parallel()

	database := postgrestest.New(t)
	ctx := context.Background()

	_, err := database.DB.Pool().Exec(ctx, `
insert into candles (source_event_id, correlation_id, occurred_at, run_id, ticker, sequence_number,
    candle_time, trading_date, session_phase, payload, disposition)
values ('c-1', 'corr', now(), 'run-1', 'SBER', 1, now(), '2026-12-01', 'MAIN_SESSION', '{}', 'UNKNOWN')`)
	if err == nil {
		t.Fatalf("expected the check constraint to reject an unknown disposition")
	}

	_, err = database.DB.Pool().Exec(ctx, `
insert into candles (source_event_id, correlation_id, occurred_at, run_id, ticker, sequence_number,
    candle_time, trading_date, session_phase, payload, disposition)
values ('c-2', 'corr', now(), 'run-1', 'SBER', 1, now(), '2026-12-01', 'MAIN_SESSION', '{}', 'DECIDED')`)
	if err != nil {
		t.Fatalf("insert candle: %v", err)
	}

	_, err = database.DB.Pool().Exec(ctx, `
insert into recommendations (recommendation_id, event_id, source_event_id, run_id, ticker, sequence_number,
    signal, confidence, suggested_quantity, data_quality, reason, envelope)
values ('rec-1', 'evt-1', 'c-2', 'run-1', 'SBER', 1, 'WAIT', 0, 0, 'OK', 'r', '{}')`)
	if err == nil {
		t.Fatalf("expected the check constraint to reject an unknown signal")
	}
}

func TestMigrateOnDirtyDatabaseFailsPermanently(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)
	if err := postgres.Migrate(params); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	db := openPool(t, params)
	if _, err := db.Pool().Exec(context.Background(), `update schema_migrations set dirty = true`); err != nil {
		t.Fatalf("mark dirty: %v", err)
	}

	err := postgres.Migrate(params)

	var dirty migrate.ErrDirty
	if !errors.As(err, &dirty) || dirty.Version != 4 {
		t.Fatalf("expected ErrDirty at version 4, got %v", err)
	}

	if errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected a dirty database not to be retryable, got %v", err)
	}
}
