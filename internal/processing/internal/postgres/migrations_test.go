package postgres_test

import (
	"io/fs"
	"regexp"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

var expectedMigrationFiles = []string{
	"migrations/000001_create_candles.down.sql",
	"migrations/000001_create_candles.up.sql",
	"migrations/000002_create_recommendations.down.sql",
	"migrations/000002_create_recommendations.up.sql",
	"migrations/000003_create_strategy_state.down.sql",
	"migrations/000003_create_strategy_state.up.sql",
	"migrations/000004_create_candles_processed_at_index.down.sql",
	"migrations/000004_create_candles_processed_at_index.up.sql",
}

func TestEmbeddedMigrationsListEveryVersionAsUpDownPair(t *testing.T) {
	t.Parallel()

	var got []string

	err := fs.WalkDir(postgres.MigrationsFS, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if !entry.IsDir() {
			got = append(got, path)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("walk embedded migrations: %v", err)
	}

	if strings.Join(got, "\n") != strings.Join(expectedMigrationFiles, "\n") {
		t.Fatalf("unexpected embedded migrations\ngot:  %v\nwant: %v", got, expectedMigrationFiles)
	}
}

func TestEmbeddedMigrationsHaveNoComments(t *testing.T) {
	t.Parallel()

	comment := regexp.MustCompile(`--|/\*`)

	for _, name := range expectedMigrationFiles {
		raw, err := postgres.MigrationsFS.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}

		if comment.Match(raw) {
			t.Fatalf("%s contains a comment", name)
		}
	}
}

func TestEveryDownMigrationDropsItsOwnTable(t *testing.T) {
	t.Parallel()

	tables := map[string]string{
		"migrations/000001_create_candles.down.sql":         "candles",
		"migrations/000002_create_recommendations.down.sql": "recommendations",
		"migrations/000003_create_strategy_state.down.sql":  "strategy_state",
	}
	for name, table := range tables {
		raw, err := postgres.MigrationsFS.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}

		if !strings.Contains(string(raw), "drop table if exists "+table+";") {
			t.Fatalf("%s must drop %s, got %q", name, table, raw)
		}
	}
}

func TestProcessedAtIndexMigrationCreatesAndDropsItsIndex(t *testing.T) {
	t.Parallel()

	up, err := postgres.MigrationsFS.ReadFile("migrations/000004_create_candles_processed_at_index.up.sql")
	if err != nil {
		t.Fatalf("read up migration: %v", err)
	}

	if !strings.Contains(string(up), "create index candles_processed_at_idx on candles (processed_at desc);") {
		t.Fatalf("expected the up migration to create candles_processed_at_idx, got %q", up)
	}

	down, err := postgres.MigrationsFS.ReadFile("migrations/000004_create_candles_processed_at_index.down.sql")
	if err != nil {
		t.Fatalf("read down migration: %v", err)
	}

	if !strings.Contains(string(down), "drop index candles_processed_at_idx;") {
		t.Fatalf("expected the down migration to drop candles_processed_at_idx, got %q", down)
	}
}
