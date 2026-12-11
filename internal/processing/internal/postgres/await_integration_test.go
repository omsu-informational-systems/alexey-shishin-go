package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres/postgrestest"
)

const awaitDeadline = 20 * time.Second

type awaitOutcome struct {
	err    error
	logs   string
	ctxErr error
}

func awaitReadyOutcome(t *testing.T, params postgres.Params) awaitOutcome {
	t.Helper()
	db := openPool(t, params)

	var logs bytes.Buffer

	ctx, cancel := context.WithTimeout(context.Background(), awaitDeadline)
	defer cancel()

	err := db.AwaitReady(ctx, slog.New(slog.NewTextHandler(&logs, nil)))

	return awaitOutcome{err: err, logs: logs.String(), ctxErr: ctx.Err()}
}

func assertPermanentAwaitFailure(t *testing.T, params postgres.Params, wantCode string) {
	t.Helper()

	outcome := awaitReadyOutcome(t, params)

	if outcome.err == nil {
		t.Fatalf("expected AwaitReady to fail")
	}

	if outcome.ctxErr != nil {
		t.Fatalf("expected AwaitReady to return before the deadline, got %v", outcome.err)
	}

	var pgErr *pgconn.PgError
	if !errors.As(outcome.err, &pgErr) || pgErr.Code != wantCode {
		t.Fatalf("expected SQLSTATE %s, got %v", wantCode, outcome.err)
	}

	if strings.Contains(outcome.err.Error(), params.Password) || strings.Contains(outcome.logs, params.Password) {
		t.Fatalf("expected the password to stay out of the error and the logs, got %v / %q", outcome.err, outcome.logs)
	}

	if strings.Contains(outcome.logs, "postgres unavailable, retrying") {
		t.Fatalf("did not expect a retry warning, got %q", outcome.logs)
	}
}

func TestAwaitReadyFailsFastOnWrongPassword(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)
	params.Password = "wrong-password-value"

	assertPermanentAwaitFailure(t, params, "28P01")
}

func TestAwaitReadyFailsFastOnMissingDatabase(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)
	params.Database += "_missing"

	assertPermanentAwaitFailure(t, params, "3D000")
}

func TestAwaitReadySucceedsOnReachableDatabase(t *testing.T) {
	t.Parallel()

	params := postgrestest.Create(t)
	db := openPool(t, params)

	ctx, cancel := context.WithTimeout(context.Background(), awaitDeadline)
	defer cancel()

	if err := db.AwaitReady(ctx, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))); err != nil {
		t.Fatalf("expected a reachable database to be ready, got %v", err)
	}
}
