package vwap

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

func TestTradingDateOfUsesPayloadValueWhenParsable(t *testing.T) {
	p := events.CandleClosedPayload{
		TradingDate: "2026-12-01",
		CandleTime:  time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC),
	}
	if got := tradingDateOf(p); got != "2026-12-01" {
		t.Fatalf("expected payload tradingDate, got %q", got)
	}
}

func TestTradingDateOfFallsBackToCandleTimeWhenEmpty(t *testing.T) {
	p := events.CandleClosedPayload{
		CandleTime: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
	}
	if got := tradingDateOf(p); got != "2026-12-01" {
		t.Fatalf("expected derived tradingDate 2026-12-01, got %q", got)
	}
}

func TestTradingDateOfFallsBackToCandleTimeWhenMalformed(t *testing.T) {
	p := events.CandleClosedPayload{
		TradingDate: "not-a-date",
		CandleTime:  time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
	}
	if got := tradingDateOf(p); got != "2026-12-01" {
		t.Fatalf("expected derived tradingDate 2026-12-01, got %q", got)
	}
}

func TestTradingDateOfMSK2130UTCIsNextDay(t *testing.T) {
	p := events.CandleClosedPayload{
		CandleTime: time.Date(2026, 12, 1, 21, 30, 0, 0, time.UTC),
	}
	if got := tradingDateOf(p); got != "2026-12-02" {
		t.Fatalf("expected 2026-12-02 at 21:30 UTC, got %q", got)
	}
}

func TestTradingDateOfMSK2059UTCIsSameDay(t *testing.T) {
	p := events.CandleClosedPayload{
		CandleTime: time.Date(2026, 12, 1, 20, 59, 0, 0, time.UTC),
	}
	if got := tradingDateOf(p); got != "2026-12-01" {
		t.Fatalf("expected 2026-12-01 at 20:59 UTC, got %q", got)
	}
}

func TestEntriesAllowedForMainSessionPhases(t *testing.T) {
	cases := map[string]bool{
		events.SessionPhaseMainSession:        true,
		events.SessionPhaseMainSessionWarmup:  true,
		events.SessionPhaseFlatten:            false,
		events.SessionPhaseOutsideMainSession: false,
		"":                                    false,
		"UNKNOWN":                             false,
	}
	for phase, want := range cases {
		if got := entriesAllowed(phase); got != want {
			t.Fatalf("entriesAllowed(%q) = %v, want %v", phase, got, want)
		}
	}
}
