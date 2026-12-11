package market_test

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func TestTradingDateUsesReportedValueWhenParsable(t *testing.T) {
	t.Parallel()

	got := market.TradingDate("2026-12-01", time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC))
	if got != "2026-12-01" {
		t.Fatalf("expected reported tradingDate, got %q", got)
	}
}

func TestTradingDateFallsBackToCandleTimeWhenEmpty(t *testing.T) {
	t.Parallel()

	got := market.TradingDate("", time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	if got != "2026-12-01" {
		t.Fatalf("expected derived tradingDate 2026-12-01, got %q", got)
	}
}

func TestTradingDateFallsBackToCandleTimeWhenMalformed(t *testing.T) {
	t.Parallel()

	got := market.TradingDate("not-a-date", time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	if got != "2026-12-01" {
		t.Fatalf("expected derived tradingDate 2026-12-01, got %q", got)
	}
}

func TestTradingDateMSK2130UTCIsNextDay(t *testing.T) {
	t.Parallel()

	got := market.TradingDate("", time.Date(2026, 12, 1, 21, 30, 0, 0, time.UTC))
	if got != "2026-12-02" {
		t.Fatalf("expected 2026-12-02 at 21:30 UTC, got %q", got)
	}
}

func TestTradingDateMSK2059UTCIsSameDay(t *testing.T) {
	t.Parallel()

	got := market.TradingDate("", time.Date(2026, 12, 1, 20, 59, 0, 0, time.UTC))
	if got != "2026-12-01" {
		t.Fatalf("expected 2026-12-01 at 20:59 UTC, got %q", got)
	}
}
