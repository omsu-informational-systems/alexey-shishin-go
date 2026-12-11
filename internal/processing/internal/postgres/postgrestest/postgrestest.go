package postgrestest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger/storecontract"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/postgres"
)

const (
	dsnEnv         = "POSTGRES_TEST_DSN"
	defaultPort    = 5432
	adminTimeout   = 30 * time.Second
	databasePrefix = "vwap_it_"
	suffixBytes    = 6
)

type Database struct {
	Params postgres.Params
	DB     *postgres.DB
	Store  *postgres.Store
}

func Create(t *testing.T) postgres.Params {
	t.Helper()

	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		t.Skipf("%s is not set, skipping the PostgreSQL integration test", dsnEnv)
	}

	admin, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse %s: %v", dsnEnv, err)
	}

	name := databasePrefix + randomSuffix(t)
	execAdmin(t, dsn, "create database "+pgx.Identifier{name}.Sanitize())
	t.Cleanup(func() {
		execAdmin(t, dsn, "drop database if exists "+pgx.Identifier{name}.Sanitize()+" with (force)")
	})

	return paramsFor(t, admin, name)
}

func New(t *testing.T) *Database {
	t.Helper()

	return NewWithCodecs(t, ledger.StateCodecRegistry{"vwap-reversion": storecontract.RawCodec{}})
}

func NewWithCodecs(t *testing.T, codecs ledger.StateCodecRegistry) *Database {
	t.Helper()

	params := Create(t)
	if err := postgres.Migrate(params); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()

	db, err := postgres.Open(ctx, params)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	t.Cleanup(db.Close)

	return &Database{Params: params, DB: db, Store: postgres.NewStore(db, codecs)}
}

func randomSuffix(t *testing.T) string {
	t.Helper()

	raw := make([]byte, suffixBytes)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("random suffix: %v", err)
	}

	return hex.EncodeToString(raw)
}

func paramsFor(t *testing.T, admin *url.URL, database string) postgres.Params {
	t.Helper()

	port := defaultPort

	if raw := admin.Port(); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			t.Fatalf("parse port in %s: %v", dsnEnv, err)
		}

		port = parsed
	}

	password, _ := admin.User.Password()

	return postgres.Params{
		Host:     admin.Hostname(),
		Port:     port,
		Database: database,
		User:     admin.User.Username(),
		Password: password,
		SSLMode:  admin.Query().Get("sslmode"),
	}
}

func execAdmin(t *testing.T, dsn, statement string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), adminTimeout)
	defer cancel()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to the admin database: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	if _, err := conn.Exec(ctx, statement); err != nil {
		t.Fatalf("%s: %v", fmt.Sprintf("admin statement %q", statement), err)
	}
}
