package candleevents_test

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candleevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/fixtures"
)

func goldenCandlePayload() candleevents.CandleClosedPayload {
	return candleevents.CandleClosedPayload{
		RunID:          "run-golden",
		GroupID:        "group-golden",
		Instrument:     candleevents.Instrument{Ticker: "GOLD", FIGI: "FIGI000GOLD", Currency: "RUB", LotSize: 10},
		Timeframe:      "1m",
		SequenceNumber: 42,
		CandleTime:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		TradingDate:    "2026-12-01",
		SessionPhase:   "MAIN_SESSION",
		Open:           "100",
		High:           "101",
		Low:            "99",
		Close:          "100.5",
		Volume:         1000,
		IsWarmup:       false,
	}
}

func TestGoldenCandlePayload(t *testing.T) {
	t.Parallel()

	fixtures.CheckGolden(t, "candle-payload.json", fixtures.MarshalGolden(t, goldenCandlePayload()))
}
