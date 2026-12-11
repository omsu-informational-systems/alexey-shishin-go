package postgres

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

const (
	connectTimeout      = 5 * time.Second
	pingTimeout         = 2 * time.Second
	awaitBackoffFloor   = 500 * time.Millisecond
	awaitBackoffCeiling = 5 * time.Second
)

type DB struct {
	pool   *pgxpool.Pool
	params Params
}

func Open(ctx context.Context, params Params) (*DB, error) {
	config, err := pgxpool.ParseConfig(params.DSN())
	if err != nil {
		return nil, fmt.Errorf("postgres: parse connection settings: %w", params.redact(err))
	}

	config.ConnConfig.ConnectTimeout = connectTimeout

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("postgres: open pool: %w", params.redact(err))
	}

	return &DB{pool: pool, params: params}, nil
}

func (d *DB) Pool() *pgxpool.Pool {
	return d.pool
}

func (d *DB) Ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()

	if err := d.pool.Ping(pingCtx); err != nil {
		return d.params.redact(err)
	}

	return nil
}

func (d *DB) Close() {
	d.pool.Close()
}

func (d *DB) AwaitReady(ctx context.Context, logger *slog.Logger) error {
	waiter := readinessWaiter{
		ping:   d.Ping,
		sleep:  retry.SleepOrDone,
		logger: logger,
		target: d.params.String(),
	}

	return waiter.await(ctx)
}

type readinessWaiter struct {
	ping   func(ctx context.Context) error
	sleep  func(ctx context.Context, d time.Duration) error
	logger *slog.Logger
	target string
}

func (w readinessWaiter) await(ctx context.Context) error {
	for attempt := 1; ; attempt++ {
		err := w.ping(ctx)
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if !isUnavailable(err) {
			return fmt.Errorf("postgres: await ready: %w", err)
		}

		w.logger.Warn("postgres unavailable, retrying",
			"attempt", attempt,
			"target", w.target,
			"error", err.Error(),
		)

		if sleepErr := w.sleep(ctx, retry.Backoff(attempt, awaitBackoffFloor, awaitBackoffCeiling)); sleepErr != nil {
			return sleepErr
		}
	}
}
