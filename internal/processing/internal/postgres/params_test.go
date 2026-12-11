package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

func testParams() postgres.Params {
	return postgres.Params{Host: "db.internal", Port: 5432, Database: "vwap", User: "vwap_user", Password: "p@ss:w/rd#1", SSLMode: "disable"}
}

func TestParamsDSNRoundTripsSpecialCharactersInPassword(t *testing.T) {
	t.Parallel()

	params := testParams()

	config, err := pgx.ParseConfig(params.DSN())
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}

	if config.Password != params.Password || config.User != params.User || config.Host != params.Host ||
		config.Port != uint16(params.Port) || config.Database != params.Database {
		t.Fatalf("dsn did not round trip: %+v", config)
	}
}

func TestParamsStringNeverContainsPassword(t *testing.T) {
	t.Parallel()

	params := testParams()

	for _, rendered := range []string{params.String(), params.String(), params.String(), fmt.Sprintf("%+v", params), params.String()} {
		if strings.Contains(rendered, params.Password) {
			t.Fatalf("rendered params leaked the password: %q", rendered)
		}
	}

	if params.String() != "postgres://vwap_user@db.internal:5432/vwap" {
		t.Fatalf("unexpected string form %q", params.String())
	}
}

func TestParamsDSNOmitsSSLModeWhenEmpty(t *testing.T) {
	t.Parallel()

	params := testParams()
	params.SSLMode = ""

	if strings.Contains(params.DSN(), "sslmode") {
		t.Fatalf("expected no sslmode in %q", params.DSN())
	}
}

func TestOpenErrorDoesNotRevealPassword(t *testing.T) {
	t.Parallel()

	params := testParams()
	params.SSLMode = "definitely-not-a-mode"

	_, err := postgres.Open(context.Background(), params)
	if err == nil {
		t.Fatalf("expected an error for an invalid sslmode")
	}

	if strings.Contains(err.Error(), params.Password) {
		t.Fatalf("error leaked the password: %q", err.Error())
	}
}

func TestRedactMasksPasswordInWrappedError(t *testing.T) {
	t.Parallel()

	params := testParams()
	original := errors.New("dial failed for user vwap_user password " + params.Password)

	redacted := postgres.RedactError(params, original)

	if strings.Contains(redacted.Error(), params.Password) {
		t.Fatalf("redacted error leaked the password: %q", redacted.Error())
	}

	if !errors.Is(redacted, original) {
		t.Fatalf("expected the original error to stay reachable through Unwrap")
	}
}
