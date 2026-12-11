package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

type fakePinger struct {
	err error
}

func (p fakePinger) Ping(context.Context) error {
	return p.err
}

func TestHealthCheckerReportsUpWhenPingSucceeds(t *testing.T) {
	t.Parallel()

	checker := postgres.NewHealthChecker(fakePinger{})

	checked := checker.Check(context.Background())
	status, details := checked.Status, checked.Details

	if checker.Name() != "postgres" || status != health.StatusUP || details != "" {
		t.Fatalf("expected postgres UP, got %q %s %q", checker.Name(), status, details)
	}
}

func TestHealthCheckerReportsDownWithoutErrorText(t *testing.T) {
	t.Parallel()

	checker := postgres.NewHealthChecker(fakePinger{err: errors.New("dial tcp 10.0.0.5:5432: password authentication failed for user secret_user")})

	checked := checker.Check(context.Background())
	status, details := checked.Status, checked.Details

	if status != health.StatusDOWN || details != "database unavailable" {
		t.Fatalf("expected DOWN with a fixed detail, got %s %q", status, details)
	}
}

func TestAwaitReadyWarnsWhileDatabaseIsUnavailableAndStopsOnContext(t *testing.T) {
	t.Parallel()

	params := postgres.Params{Host: "127.0.0.1", Port: 1, Database: "vwap", User: "vwap_user", Password: "super-secret", SSLMode: "disable"}

	db, err := postgres.Open(context.Background(), params)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	var logs bytes.Buffer

	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	err = db.AwaitReady(ctx, slog.New(slog.NewTextHandler(&logs, nil)))

	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the context error once the wait was cancelled, got %v", err)
	}

	out := logs.String()
	if !strings.Contains(out, "postgres unavailable, retrying") || !strings.Contains(out, "level=WARN") {
		t.Fatalf("expected a warn about the unavailable database, got %q", out)
	}

	if strings.Contains(out, params.Password) {
		t.Fatalf("log leaked the password: %q", out)
	}
}

func TestPingOfUnavailableDatabaseFailsWithoutRevealingPassword(t *testing.T) {
	t.Parallel()

	params := postgres.Params{Host: "127.0.0.1", Port: 1, Database: "vwap", User: "vwap_user", Password: "super-secret", SSLMode: "disable"}

	db, err := postgres.Open(context.Background(), params)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	err = db.Ping(context.Background())
	if err == nil {
		t.Fatalf("expected a ping error")
	}

	if strings.Contains(err.Error(), params.Password) {
		t.Fatalf("ping error leaked the password: %q", err.Error())
	}
}
