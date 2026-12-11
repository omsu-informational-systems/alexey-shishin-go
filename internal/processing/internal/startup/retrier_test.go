package startup_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/startup"
)

type recordedRetrier struct {
	*startup.Retrier
	logs   *bytes.Buffer
	sleeps []time.Duration
}

func newRecordedRetrier(t *testing.T) *recordedRetrier {
	t.Helper()

	recorded := &recordedRetrier{logs: &bytes.Buffer{}}
	recorded.Retrier = startup.NewTestRetrier(
		slog.New(slog.NewJSONHandler(recorded.logs, nil)),
		func(ctx context.Context, d time.Duration) error {
			recorded.sleeps = append(recorded.sleeps, d)

			return ctx.Err()
		},
	)

	return recorded
}

func (r *recordedRetrier) warnings(t *testing.T) []map[string]any {
	t.Helper()

	var lines []map[string]any

	for _, raw := range strings.Split(strings.TrimSpace(r.logs.String()), "\n") {
		if raw == "" {
			continue
		}

		var line map[string]any
		if err := json.Unmarshal([]byte(raw), &line); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", raw, err)
		}

		lines = append(lines, line)
	}

	return lines
}

func unavailable() error {
	return fmt.Errorf("postgres: migrate up: %w: connection refused", ledger.ErrUnavailable)
}

type scriptedCall struct {
	errs  []error
	calls int
}

func (s *scriptedCall) call() error {
	index := s.calls

	s.calls++
	if index < len(s.errs) {
		return s.errs[index]
	}

	return nil
}

func TestRetrierRepeatsUntilStorageRecovers(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	script := &scriptedCall{errs: []error{unavailable(), unavailable(), unavailable(), unavailable(), unavailable()}}

	if err := retrier.Do(context.Background(), "database migration", script.call); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if script.calls != 6 {
		t.Fatalf("expected 6 calls, got %d", script.calls)
	}

	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second}
	if fmt.Sprint(retrier.sleeps) != fmt.Sprint(want) {
		t.Fatalf("expected pauses %v, got %v", want, retrier.sleeps)
	}

	warnings := retrier.warnings(t)
	if len(warnings) != 5 {
		t.Fatalf("expected 5 warnings, got %d: %s", len(warnings), retrier.logs.String())
	}

	for i, line := range warnings {
		if line["level"] != "WARN" || line["msg"] != "storage unavailable, retrying" {
			t.Fatalf("warning %d: unexpected level/msg: %v", i, line)
		}

		if line["operation"] != "database migration" {
			t.Fatalf("warning %d: expected operation %q, got %v", i, "database migration", line["operation"])
		}

		if line["attempt"] != float64(i+1) {
			t.Fatalf("warning %d: expected attempt %d, got %v", i, i+1, line["attempt"])
		}
	}
}

func TestRetrierStopsOnFirstSuccessWithoutPause(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	script := &scriptedCall{}

	if err := retrier.Do(context.Background(), "database migration", script.call); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if script.calls != 1 || len(retrier.sleeps) != 0 || retrier.logs.Len() != 0 {
		t.Fatalf("expected one call, no pauses, no logs; got calls=%d sleeps=%v logs=%q", script.calls, retrier.sleeps, retrier.logs.String())
	}
}

func TestRetrierDoesNotRepeatPermanentError(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	permanent := errors.New("migration 3 failed: syntax error")
	script := &scriptedCall{errs: []error{permanent, nil}}

	err := retrier.Do(context.Background(), "database migration", script.call)

	if !errors.Is(err, permanent) {
		t.Fatalf("expected the permanent error, got %v", err)
	}

	if script.calls != 1 {
		t.Fatalf("expected 1 call, got %d", script.calls)
	}

	if len(retrier.sleeps) != 0 {
		t.Fatalf("expected no pauses, got %v", retrier.sleeps)
	}

	if retrier.logs.Len() != 0 {
		t.Fatalf("expected no warnings, got %s", retrier.logs.String())
	}
}

func TestRetrierAbortsWhenContextIsCancelledDuringPause(t *testing.T) {
	t.Parallel()

	retrier := newRecordedRetrier(t)
	ctx, cancel := context.WithCancel(context.Background())
	script := &scriptedCall{errs: []error{unavailable(), unavailable(), unavailable()}}
	call := func() error {
		err := script.call()
		if script.calls == 2 {
			cancel()
		}

		return err
	}

	err := retrier.Do(ctx, "strategy state restore", call)
	if err == nil {
		t.Fatal("expected an error after cancellation")
	}

	if !strings.HasPrefix(err.Error(), "strategy state restore: retry aborted: ") {
		t.Fatalf("unexpected error text: %v", err)
	}

	if !errors.Is(err, ledger.ErrUnavailable) {
		t.Fatalf("expected the error to keep ErrUnavailable, got %v", err)
	}

	if script.calls != 2 {
		t.Fatalf("expected 2 calls before the abort, got %d", script.calls)
	}

	if len(retrier.sleeps) != 2 {
		t.Fatalf("expected 2 pauses, got %v", retrier.sleeps)
	}
}

func TestNewRetrierPausesUntilContextIsDone(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	retrier := startup.NewRetrier(slog.New(slog.NewJSONHandler(&logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	script := &scriptedCall{errs: []error{unavailable(), unavailable()}}

	err := retrier.Do(ctx, "database migration", script.call)

	if !errors.Is(err, ledger.ErrUnavailable) || !strings.HasPrefix(err.Error(), "database migration: retry aborted: ") {
		t.Fatalf("expected retry aborted with ErrUnavailable, got %v", err)
	}

	if script.calls != 1 {
		t.Fatalf("expected 1 call, got %d", script.calls)
	}
}
