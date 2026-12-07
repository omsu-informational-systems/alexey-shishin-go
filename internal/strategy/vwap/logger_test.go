package vwap

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

func wideWindowSnapshot(t *testing.T) strategy.StateSnapshot {
	t.Helper()
	wide := newTestReversion(t, Params{Window: 5, MinCandles: 2, EntryDeviation: 0.05, ExitDeviation: 0.01, EntryLots: 1, AllowShort: true})
	wide.Advance(buildCandle("run-1", "SBER", 1, minute(0), "2026-12-01", string(market.SessionPhaseMainSession), 100, 10, false))

	snapshot, err := wide.Snapshot(stateKey)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	return snapshot
}

func jsonLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()

	var lines []map[string]any

	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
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

func replaceDefaultLogger(t *testing.T, logger *slog.Logger) {
	t.Helper()

	previous := slog.Default()

	slog.SetDefault(logger)
	t.Cleanup(func() { slog.SetDefault(previous) })
}

func TestNewWithLoggerWritesParamsWarningToGivenLogger(t *testing.T) {
	var defaultLogs bytes.Buffer
	replaceDefaultLogger(t, slog.New(slog.NewJSONHandler(&defaultLogs, nil)))

	var serviceLogs bytes.Buffer

	reversion, err := NewWithLogger(stateTestParams(), slog.New(slog.NewJSONHandler(&serviceLogs, nil)))
	if err != nil {
		t.Fatalf("NewWithLogger: %v", err)
	}

	if err := reversion.Restore(wideWindowSnapshot(t)); err != nil {
		t.Fatalf("restore: %v", err)
	}

	lines := jsonLines(t, &serviceLogs)
	if len(lines) != 1 {
		t.Fatalf("expected exactly one line in the service log, got %d: %s", len(lines), serviceLogs.String())
	}

	if level := lines[0]["level"]; level != "WARN" {
		t.Fatalf("expected level WARN, got %v", level)
	}

	if msg, _ := lines[0]["msg"].(string); !strings.HasPrefix(msg, "vwap params differ") {
		t.Fatalf("expected msg to start with %q, got %q", "vwap params differ", msg)
	}

	if defaultLogs.Len() != 0 {
		t.Fatalf("expected nothing in the default logger, got %s", defaultLogs.String())
	}
}

func TestNewFallsBackToDefaultLogger(t *testing.T) {
	var defaultLogs bytes.Buffer
	replaceDefaultLogger(t, slog.New(slog.NewJSONHandler(&defaultLogs, nil)))

	reversion, err := New(stateTestParams())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if err := reversion.Restore(wideWindowSnapshot(t)); err != nil {
		t.Fatalf("restore: %v", err)
	}

	lines := jsonLines(t, &defaultLogs)
	if len(lines) != 1 {
		t.Fatalf("expected exactly one line in the default log, got %d: %s", len(lines), defaultLogs.String())
	}

	if msg, _ := lines[0]["msg"].(string); !strings.HasPrefix(msg, "vwap params differ") {
		t.Fatalf("expected msg to start with %q, got %q", "vwap params differ", msg)
	}
}

func TestNewWithLoggerRejectsInvalidParams(t *testing.T) {
	var serviceLogs bytes.Buffer
	if _, err := NewWithLogger(Params{}, slog.New(slog.NewJSONHandler(&serviceLogs, nil))); err == nil {
		t.Fatal("expected an error for invalid params")
	}
}
