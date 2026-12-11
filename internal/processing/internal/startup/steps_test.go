package startup_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/startup"
)

type fakeAwaiter struct {
	err    error
	calls  int
	logger *slog.Logger
	cancel context.CancelFunc
}

func (f *fakeAwaiter) AwaitReady(_ context.Context, logger *slog.Logger) error {
	f.calls++

	f.logger = logger
	if f.cancel != nil {
		f.cancel()
	}

	return f.err
}

type fakeRestorer struct {
	script *scriptedCall
	cancel context.CancelFunc
}

func (f *fakeRestorer) Restore(context.Context) error {
	err := f.script.call()
	if f.cancel != nil && f.script.calls == 2 {
		f.cancel()
	}

	return err
}

func asFailure(t *testing.T, err error) *startup.Failure {
	t.Helper()

	var failure *startup.Failure
	if !errors.As(err, &failure) {
		t.Fatalf("expected *startup.Failure, got %T: %v", err, err)
	}

	return failure
}

func requireNotFailure(t *testing.T, err error) {
	t.Helper()

	var failure *startup.Failure
	if errors.As(err, &failure) {
		t.Fatalf("cancellation must not be reported as a failure: %v", err)
	}

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected the context error, got %v", err)
	}
}

func TestAwaitDatabaseSucceeds(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	awaiter := &fakeAwaiter{}

	if err := startup.AwaitDatabase(context.Background(), awaiter, logger); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if awaiter.calls != 1 || awaiter.logger != logger {
		t.Fatalf("expected one call with the given logger, got calls=%d", awaiter.calls)
	}
}

func TestAwaitDatabaseReportsPersistentErrorAsFailure(t *testing.T) {
	t.Parallel()

	cause := errors.New("postgres: await ready: password authentication failed")

	err := startup.AwaitDatabase(context.Background(), &fakeAwaiter{err: cause}, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))

	failure := asFailure(t, err)
	if failure.Message != "postgres connection failed, check POSTGRES_* settings" {
		t.Fatalf("unexpected message: %q", failure.Message)
	}

	if !errors.Is(failure.Err, cause) || !errors.Is(err, cause) {
		t.Fatalf("expected the failure to carry the cause, got %v", failure.Err)
	}
}

func TestAwaitDatabaseCancellationIsNotFailure(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	awaiter := &fakeAwaiter{err: context.Canceled, cancel: cancel}

	err := startup.AwaitDatabase(ctx, awaiter, slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)))

	requireNotFailure(t, err)
}

func TestApplyMigrationsSucceeds(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	script := &scriptedCall{}

	if err := startup.ApplyMigrations(context.Background(), retrier, script.call); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if script.calls != 1 {
		t.Fatalf("expected 1 call, got %d", script.calls)
	}
}

func TestApplyMigrationsRetriesTransientErrorsThenSucceeds(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	script := &scriptedCall{errs: []error{unavailable(), unavailable(), unavailable()}}

	if err := startup.ApplyMigrations(context.Background(), retrier, script.call); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if script.calls != 4 {
		t.Fatalf("expected 4 calls, got %d", script.calls)
	}

	warnings := retrier.warnings(t)
	if len(warnings) != 3 || warnings[0]["operation"] != "database migration" {
		t.Fatalf("expected 3 warnings for %q, got %s", "database migration", retrier.logs.String())
	}
}

func TestApplyMigrationsReportsPersistentErrorAsFailure(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	cause := errors.New("migration 3 failed: syntax error")
	script := &scriptedCall{errs: []error{cause}}

	err := startup.ApplyMigrations(context.Background(), retrier, script.call)

	failure := asFailure(t, err)
	if failure.Message != "database migration failed" {
		t.Fatalf("unexpected message: %q", failure.Message)
	}

	if !errors.Is(err, cause) {
		t.Fatalf("expected the failure to wrap the cause, got %v", err)
	}

	if script.calls != 1 || len(retrier.sleeps) != 0 {
		t.Fatalf("expected one call and no pauses, got calls=%d sleeps=%v", script.calls, retrier.sleeps)
	}
}

func TestApplyMigrationsCancellationIsNotFailure(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	ctx, cancel := context.WithCancel(context.Background())
	script := &scriptedCall{errs: []error{unavailable(), unavailable(), unavailable()}}
	migrate := func() error {
		err := script.call()
		if script.calls == 2 {
			cancel()
		}

		return err
	}

	err := startup.ApplyMigrations(ctx, retrier, migrate)

	requireNotFailure(t, err)
}

func TestRestoreStateSucceeds(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	restorer := &fakeRestorer{script: &scriptedCall{}}

	if err := startup.RestoreState(context.Background(), retrier, restorer); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if restorer.script.calls != 1 {
		t.Fatalf("expected 1 call, got %d", restorer.script.calls)
	}
}

func TestRestoreStateRetriesTransientErrorsThenSucceeds(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	restorer := &fakeRestorer{script: &scriptedCall{errs: []error{unavailable(), unavailable()}}}

	if err := startup.RestoreState(context.Background(), retrier, restorer); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if restorer.script.calls != 3 {
		t.Fatalf("expected 3 calls, got %d", restorer.script.calls)
	}

	warnings := retrier.warnings(t)
	if len(warnings) != 2 || warnings[0]["operation"] != "strategy state restore" {
		t.Fatalf("expected 2 warnings for %q, got %s", "strategy state restore", retrier.logs.String())
	}
}

func TestRestoreStateReportsPersistentErrorAsFailure(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	cause := errors.New("ledger: restore: unsupported state version")
	restorer := &fakeRestorer{script: &scriptedCall{errs: []error{cause}}}

	err := startup.RestoreState(context.Background(), retrier, restorer)

	failure := asFailure(t, err)
	if failure.Message != "strategy state restore failed" {
		t.Fatalf("unexpected message: %q", failure.Message)
	}

	if !errors.Is(err, cause) {
		t.Fatalf("expected the failure to wrap the cause, got %v", err)
	}

	if restorer.script.calls != 1 {
		t.Fatalf("expected 1 call, got %d", restorer.script.calls)
	}
}

func TestRestoreStateCancellationIsNotFailure(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	ctx, cancel := context.WithCancel(context.Background())
	restorer := &fakeRestorer{script: &scriptedCall{errs: []error{unavailable(), unavailable(), unavailable()}}, cancel: cancel}

	err := startup.RestoreState(ctx, retrier, restorer)

	requireNotFailure(t, err)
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
