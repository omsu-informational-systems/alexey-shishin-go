package market_test

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func TestCandleClosedExposesEnvelopeFieldsAndCandle(t *testing.T) {
	t.Parallel()

	candle, err := market.NewCandle(market.CandleParams{
		RunID:          "run-1",
		Instrument:     market.Instrument{Ticker: "SBER"},
		SequenceNumber: 1,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	})
	if err != nil {
		t.Fatalf("new candle: %v", err)
	}

	occurredAt := time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)
	cc := market.NewCandleClosed("event-1", "corr-1", occurredAt, candle)

	if cc.EventID() != "event-1" {
		t.Fatalf("expected eventId event-1, got %q", cc.EventID())
	}

	if cc.CorrelationID() != "corr-1" {
		t.Fatalf("expected correlationId corr-1, got %q", cc.CorrelationID())
	}

	if !cc.OccurredAt().Equal(occurredAt) {
		t.Fatalf("expected occurredAt %v, got %v", occurredAt, cc.OccurredAt())
	}

	if cc.Candle().RunID() != "run-1" || cc.Candle().Instrument().Ticker != "SBER" {
		t.Fatalf("unexpected candle %+v", cc.Candle())
	}
}
