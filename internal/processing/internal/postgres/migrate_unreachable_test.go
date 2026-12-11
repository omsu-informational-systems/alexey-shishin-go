package postgres_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

func TestMigrateOnUnreachableServerReportsUnavailableWithoutPassword(t *testing.T) {
	t.Parallel()

	params := postgres.Params{Host: "127.0.0.1", Port: 1, Database: "vwap", User: "vwap_user", Password: "pg-secret-value", SSLMode: "disable"}

	err := postgres.Migrate(params)

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for a refused connection, got %v", err)
	}

	if strings.Contains(err.Error(), params.Password) {
		t.Fatalf("expected the password to stay out of the error, got %v", err)
	}
}
