package postgres

import (
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	pgxmigrate "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

//go:embed migrations/*.sql
var migrationsFS embed.FS

const (
	migrationsDir    = "migrations"
	sourceName       = "iofs"
	databaseDriverID = "pgx5"
)

type Migrator struct {
	migrate *migrate.Migrate
	params  Params
}

func newMigrationConnConfig(params Params) (*pgx.ConnConfig, error) {
	connConfig, err := pgx.ParseConfig(params.DSN())
	if err != nil {
		return nil, fmt.Errorf("postgres: parse connection settings: %w", params.redact(err))
	}

	connConfig.ConnectTimeout = connectTimeout

	return connConfig, nil
}

func NewMigrator(params Params) (*Migrator, error) {
	connConfig, err := newMigrationConnConfig(params)
	if err != nil {
		return nil, err
	}

	db := stdlib.OpenDB(*connConfig)

	driver, err := pgxmigrate.WithInstance(db, &pgxmigrate.Config{})
	if err != nil {
		closeQuietly(db)

		return nil, classifyMigrationError("migration driver", params.redact(err))
	}

	source, err := iofs.New(migrationsFS, migrationsDir)
	if err != nil {
		closeQuietly(db)

		return nil, fmt.Errorf("postgres: migration source: %w", err)
	}

	instance, err := migrate.NewWithInstance(sourceName, source, databaseDriverID, driver)
	if err != nil {
		_ = source.Close()

		closeQuietly(db)

		return nil, fmt.Errorf("postgres: migration setup: %w", params.redact(err))
	}

	return &Migrator{migrate: instance, params: params}, nil
}

func closeQuietly(db *sql.DB) {
	_ = db.Close()
}

func (m *Migrator) Up() error {
	if err := m.migrate.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return classifyMigrationError("migrate up", m.params.redact(err))
	}

	return nil
}

func (m *Migrator) Down() error {
	if err := m.migrate.Down(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("postgres: migrate down: %w", m.params.redact(err))
	}

	return nil
}

type MigrationVersion struct {
	Version uint
	Dirty   bool
}

func (m *Migrator) Version() (MigrationVersion, error) {
	version, dirty, err := m.migrate.Version()
	if err != nil {
		return MigrationVersion{}, fmt.Errorf("postgres: migration version: %w", m.params.redact(err))
	}

	return MigrationVersion{Version: version, Dirty: dirty}, nil
}

func (m *Migrator) Close() error {
	sourceErr, databaseErr := m.migrate.Close()

	return errors.Join(sourceErr, databaseErr)
}

func Migrate(params Params) error {
	migrator, err := NewMigrator(params)
	if err != nil {
		return err
	}
	defer func() { _ = migrator.Close() }()

	return migrator.Up()
}
