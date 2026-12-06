package vwap

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

var moscow = time.FixedZone("MSK", 3*60*60)

const tradingDateLayout = "2006-01-02"

func tradingDateOf(payload events.CandleClosedPayload) string {
	if payload.TradingDate != "" {
		if _, err := time.Parse(tradingDateLayout, payload.TradingDate); err == nil {
			return payload.TradingDate
		}
	}
	return payload.CandleTime.In(moscow).Format(tradingDateLayout)
}

func entriesAllowed(phase string) bool {
	return phase == events.SessionPhaseMainSession || phase == events.SessionPhaseMainSessionWarmup
}
