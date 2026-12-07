package postgres

import (
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/ledger"
)

func TestMigrateOnUnreachableServerReportsUnavailableWithoutPassword(t *testing.T) {
	params := Params{Host: "127.0.0.1", Port: 1, Database: "vwap", User: "vwap_user", Password: "pg-secret-value", SSLMode: "disable"}

	err := Migrate(params)

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable for a refused connection, got %v", err)
	}

	if strings.Contains(err.Error(), params.Password) {
		t.Fatalf("expected the password to stay out of the error, got %v", err)
	}
}
