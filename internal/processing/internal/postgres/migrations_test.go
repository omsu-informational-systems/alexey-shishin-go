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
