package startup_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/startup"
)

type fakeAwaiter struct {
	err error
}

func (f fakeAwaiter) AwaitReady(context.Context, *slog.Logger) error {
	return f.err
}

type restorerFunc func() error

func (f restorerFunc) Restore(context.Context) error {
	return f()
}

type startupStep struct {
	name           string
	failureMessage string
	cancelledCause error
	run            func(t *testing.T, ctx context.Context, cause error) error
}

func startupSteps() []startupStep {
	return []startupStep{
		{
			name:           "await database",
			failureMessage: "postgres connection failed, check POSTGRES_* settings",
			cancelledCause: context.Canceled,
			run: func(_ *testing.T, ctx context.Context, cause error) error {
				return startup.AwaitDatabase(ctx, fakeAwaiter{err: cause}, slog.New(slog.DiscardHandler))
			},
		},
		{
			name:           "apply migrations",
			failureMessage: "database migration failed",
			cancelledCause: unavailable(),
			run: func(t *testing.T, ctx context.Context, cause error) error {
				t.Helper()

				return startup.ApplyMigrations(ctx, newRecordedRetrier(t), func() error { return cause })
			},
		},
		{
			name:           "restore state",
			failureMessage: "strategy state restore failed",
			cancelledCause: unavailable(),
			run: func(t *testing.T, ctx context.Context, cause error) error {
				t.Helper()

				return startup.RestoreState(ctx, newRecordedRetrier(t), restorerFunc(func() error { return cause }))
			},
		},
	}
}

func TestStartupStepsClassifyTheirOutcome(t *testing.T) {
	t.Parallel()

	for _, step := range startupSteps() {
		t.Run(step.name+"/succeeds", func(t *testing.T) {
			t.Parallel()

			if err := step.run(t, context.Background(), nil); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})

		t.Run(step.name+"/persistent error is a failure", func(t *testing.T) {
			t.Parallel()

			cause := errors.New("permanent cause")
			err := step.run(t, context.Background(), cause)

			var failure *startup.Failure
			if !errors.As(err, &failure) {
				t.Fatalf("expected *startup.Failure, got %T: %v", err, err)
			}

			if failure.Message != step.failureMessage {
				t.Fatalf("unexpected message: %q", failure.Message)
			}

			if !errors.Is(err, cause) {
				t.Fatalf("expected the failure to wrap the cause, got %v", err)
			}
		})

		t.Run(step.name+"/cancellation is not a failure", func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			err := step.run(t, ctx, step.cancelledCause)

			var failure *startup.Failure
			if errors.As(err, &failure) {
				t.Fatalf("cancellation must not be reported as a failure: %v", err)
			}

			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected the context error, got %v", err)
			}
		})
	}
}

func TestFailureExposesMessageAndCause(t *testing.T) {
	t.Parallel()

	cause := errors.New("boom")
	failure := &startup.Failure{Message: "database migration failed", Err: cause}

	if !strings.Contains(failure.Error(), "database migration failed") || !strings.Contains(failure.Error(), "boom") {
		t.Fatalf("unexpected error text: %q", failure.Error())
	}

	if !errors.Is(failure, cause) {
		t.Fatal("expected Unwrap to expose the cause")
	}
}
