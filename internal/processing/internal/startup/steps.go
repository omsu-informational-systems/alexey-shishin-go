package startup

import (
	"context"
	"log/slog"
)

const (
	awaitDatabaseMessage   = "postgres connection failed, check POSTGRES_* settings"
	applyMigrationsMessage = "database migration failed"
	restoreStateMessage    = "strategy state restore failed"

	migrationOperation    = "database migration"
	stateRestoreOperation = "strategy state restore"
)

type readinessAwaiter interface {
	AwaitReady(ctx context.Context, logger *slog.Logger) error
}

type stateRestorer interface {
	Restore(ctx context.Context) error
}

type retrier interface {
	Do(ctx context.Context, operation string, call func() error) error
}

func AwaitDatabase(ctx context.Context, awaiter readinessAwaiter, logger *slog.Logger) error {
	return classify(ctx, awaitDatabaseMessage, awaiter.AwaitReady(ctx, logger))
}

func ApplyMigrations(ctx context.Context, retries retrier, migrate func() error) error {
	return classify(ctx, applyMigrationsMessage, retries.Do(ctx, migrationOperation, migrate))
}

func RestoreState(ctx context.Context, retries retrier, restorer stateRestorer) error {
	restore := func() error { return restorer.Restore(ctx) }

	return classify(ctx, restoreStateMessage, retries.Do(ctx, stateRestoreOperation, restore))
}

func classify(ctx context.Context, message string, err error) error {
	if err == nil {
		return nil
	}

	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	return &Failure{Message: message, Err: err}
}
