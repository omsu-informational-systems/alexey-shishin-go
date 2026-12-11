package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

func TestClassifyMapsTransientFailuresToErrUnavailable(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"connection exception":    &pgconn.PgError{Code: "08006"},
		"admin shutdown":          &pgconn.PgError{Code: "57P01"},
		"cannot connect now":      &pgconn.PgError{Code: "57P03"},
		"too many connections":    &pgconn.PgError{Code: "53300"},
		"deadline exceeded":       context.DeadlineExceeded,
		"wrapped deadline":        fmt.Errorf("query: %w", context.DeadlineExceeded),
		"unexpected eof":          io.ErrUnexpectedEOF,
		"eof":                     io.EOF,
		"connect error":           &pgconn.ConnectError{},
		"wrapped connection code": fmt.Errorf("commit: %w", &pgconn.PgError{Code: "08003"}),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := postgres.Classify("op", cause)

			if !errors.Is(err, ledger.ErrUnavailable) {
				t.Fatalf("expected ErrUnavailable, got %v", err)
			}

			if errors.Is(err, ledger.ErrAlreadyRecorded) {
				t.Fatalf("did not expect ErrAlreadyRecorded")
			}
		})
	}
}

func TestClassifyKeepsPermanentFailuresPermanent(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"unique violation on other constraint": &pgconn.PgError{Code: "23505", ConstraintName: "recommendations_pkey"},
		"foreign key violation":                &pgconn.PgError{Code: "23503"},
		"check violation":                      &pgconn.PgError{Code: "23514"},
		"syntax error":                         &pgconn.PgError{Code: "42601"},
		"context canceled":                     context.Canceled,
		"plain error":                          errors.New("boom"),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := postgres.Classify("op", cause)

			if errors.Is(err, ledger.ErrUnavailable) || errors.Is(err, ledger.ErrAlreadyRecorded) {
				t.Fatalf("expected a plain permanent error, got %v", err)
			}

			if !errors.Is(err, cause) {
				t.Fatalf("expected the cause to stay reachable, got %v", err)
			}
		})
	}
}

func TestClassifyMapsCandlePrimaryKeyViolationToErrAlreadyRecorded(t *testing.T) {
	t.Parallel()

	err := postgres.Classify("save decision", &pgconn.PgError{Code: "23505", ConstraintName: "candles_pkey"})

	if !errors.Is(err, ledger.ErrAlreadyRecorded) {
		t.Fatalf("expected ErrAlreadyRecorded, got %v", err)
	}

	if errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("did not expect ErrUnavailable")
	}
}

func TestClassifyPassesNilThrough(t *testing.T) {
	t.Parallel()

	if err := postgres.Classify("op", nil); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestClassifyMigrationMapsConnectionFailuresToErrUnavailable(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"connect error":          &pgconn.ConnectError{},
		"lock failed on dropped": &database.Error{OrigErr: &pgconn.PgError{Code: "08006"}, Err: "try lock failed"},
		"admin shutdown":         &database.Error{OrigErr: &pgconn.PgError{Code: "57P01"}},
		"too many connections":   &database.Error{OrigErr: &pgconn.PgError{Code: "53300"}},
		"statement lost link":    database.Error{OrigErr: io.ErrUnexpectedEOF, Err: "migration failed"},
		"wrapped deadline":       fmt.Errorf("ping: %w", context.DeadlineExceeded),
		"joined unlock failure":  errors.Join(errors.New("first"), &database.Error{OrigErr: &pgconn.PgError{Code: "57P03"}}),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := postgres.ClassifyMigration("migrate up", cause)

			if !errors.Is(err, ledger.ErrUnavailable) {
				t.Fatalf("expected ErrUnavailable, got %v", err)
			}
		})
	}
}

func TestClassifyMigrationKeepsPermanentFailuresPermanent(t *testing.T) {
	t.Parallel()

	cases := map[string]error{
		"sql syntax error":   database.Error{OrigErr: &pgconn.PgError{Code: "42601"}, Err: "migration failed"},
		"duplicate relation": &database.Error{OrigErr: &pgconn.PgError{Code: "42P07"}},
		"dirty version":      migrate.ErrDirty{Version: 4},
		"locked":             migrate.ErrLocked,
		"plain error":        errors.New("boom"),
		"context canceled":   context.Canceled,
		"dirty beats outage": errors.Join(migrate.ErrDirty{Version: 4}, &database.Error{OrigErr: &pgconn.PgError{Code: "08006"}}),
		"wrapped dirty":      fmt.Errorf("migrate: %w", migrate.ErrDirty{Version: 2}),
	}
	for name, cause := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := postgres.ClassifyMigration("migrate up", cause)

			if errors.Is(err, ledger.ErrUnavailable) {
				t.Fatalf("expected a permanent error, got %v", err)
			}

			if !strings.Contains(err.Error(), cause.Error()) {
				t.Fatalf("expected the cause text to stay in the error, got %v", err)
			}
		})
	}
}

func TestClassifyMigrationPassesNilThrough(t *testing.T) {
	t.Parallel()

	if err := postgres.ClassifyMigration("migrate up", nil); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}
