package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/ledger"
)

func TestStoreOnUnreachableServerReportsUnavailableWithoutPassword(t *testing.T) {
	ctx := context.Background()
	params := Params{Host: "127.0.0.1", Port: 1, Database: "vwap", User: "vwap_user", Password: "pg-secret-value", SSLMode: "disable"}

	db, err := Open(ctx, params)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	store := NewStore(db, nil)

	_, _, findErr := store.FindCandle(ctx, "c-1")
	saveErr := store.MarkPublished(ctx, "c-1")

	for name, got := range map[string]error{"find": findErr, "mark": saveErr} {
		if !errors.Is(got, ledger.ErrUnavailable) {
			t.Fatalf("%s: expected ErrUnavailable for a refused connection, got %v", name, got)
		}
	}

	if pingErr := db.Ping(ctx); pingErr == nil || strings.Contains(pingErr.Error(), params.Password) {
		t.Fatalf("expected a ping error without the password, got %v", pingErr)
	}
}
