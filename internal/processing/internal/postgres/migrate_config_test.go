package postgres_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

func TestMigrationConnConfigBoundsEveryConnectionAttempt(t *testing.T) {
	t.Parallel()

	params := postgres.Params{Host: "db.internal", Port: 5432, Database: "vwap", User: "vwap_user", Password: "pg-secret-value", SSLMode: "disable"}

	config, err := postgres.MigrationConnConfig(params)
	if err != nil {
		t.Fatalf("migration conn config: %v", err)
	}

	if config.ConnectTimeout != postgres.ConnectTimeout {
		t.Fatalf("expected connect timeout %v, got %v", postgres.ConnectTimeout, config.ConnectTimeout)
	}

	if config.Host != params.Host || config.Database != params.Database || config.User != params.User {
		t.Fatalf("expected the config to carry the params, got host=%q db=%q user=%q", config.Host, config.Database, config.User)
	}
}
