package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/config"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/postgres"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/startup"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy/vwap/statecodec"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

func stateCodecs() ledger.StateCodecRegistry {
	return ledger.StateCodecRegistry{
		vwap.StrategyName(): statecodec.New(),
	}
}

type storage struct {
	params  postgres.Params
	db      *postgres.DB
	store   *postgres.Store
	retries *startup.Retrier
	logger  *slog.Logger
}

func postgresParams(cfg config.Postgres) postgres.Params {
	return postgres.Params{
		Host:     cfg.Host,
		Port:     cfg.Port,
		Database: cfg.Database,
		User:     cfg.User,
		Password: cfg.Password,
		SSLMode:  cfg.SSLMode,
	}
}

func openStorage(ctx context.Context, cfg config.Postgres, logger *slog.Logger) *storage {
	params := postgresParams(cfg)

	db, err := postgres.Open(ctx, params)
	if err != nil {
		fatal(logger, "postgres setup failed", err)
	}

	return &storage{
		params:  params,
		db:      db,
		store:   postgres.NewStore(db, stateCodecs()),
		retries: startup.NewRetrier(logger),
		logger:  logger,
	}
}

func (s *storage) healthChecker() health.Checker {
	return postgres.NewHealthChecker(s.db)
}

func (s *storage) prepare(ctx context.Context) bool {
	if !proceed(s.logger, startup.AwaitDatabase(ctx, s.db, s.logger)) {
		return false
	}

	migrate := func() error { return postgres.Migrate(s.params) }
	if !proceed(s.logger, startup.ApplyMigrations(ctx, s.retries, migrate)) {
		return false
	}

	s.logger.Info("database migrations applied", "target", s.params.String())

	return true
}

func (s *storage) Close() {
	s.db.Close()
}

func restoreState(ctx context.Context, restorer *ledger.Restorer, retries *startup.Retrier, logger *slog.Logger) bool {
	return proceed(logger, startup.RestoreState(ctx, retries, restorer))
}

func proceed(logger *slog.Logger, err error) bool {
	if err == nil {
		return true
	}

	var failure *startup.Failure
	if errors.As(err, &failure) {
		fatal(logger, failure.Message, failure.Err)
	}

	return false
}
