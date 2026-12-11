package messaging

import (
	"strings"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events/candleevents"
)

const eventTypeCandleClosed = "market.candle.closed"

type InvalidCandleMessageError struct {
	Problems []string
}

func (e *InvalidCandleMessageError) Error() string {
	return "messaging: invalid candle message: " + strings.Join(e.Problems, "; ")
}

func validateCandleEnvelope(env *events.Envelope) error {
	var problems []string

	if env.EventID == "" {
		problems = append(problems, "missing eventId")
	}

	if env.EventType != eventTypeCandleClosed {
		problems = append(problems, "unexpected eventType")
	}

	if env.SchemaVersion == "" {
		problems = append(problems, "missing schemaVersion")
	}

	if env.OccurredAt.IsZero() {
		problems = append(problems, "missing occurredAt")
	}

	if env.CorrelationID == "" {
		problems = append(problems, "missing correlationId")
	}

	if env.Producer == "" {
		problems = append(problems, "missing producer")
	}

	if env.Payload == nil {
		problems = append(problems, "missing payload")
	}

	if len(problems) > 0 {
		return &InvalidCandleMessageError{Problems: problems}
	}

	return nil
}

func candleParamsOf(payload *candleevents.CandleClosedPayload) market.CandleParams {
	instrument := market.Instrument{
		Ticker:   payload.Instrument.Ticker,
		FIGI:     payload.Instrument.FIGI,
		Currency: payload.Instrument.Currency,
		LotSize:  payload.Instrument.LotSize,
	}

	return market.CandleParams{
		RunID:               payload.RunID,
		GroupID:             payload.GroupID,
		Instrument:          instrument,
		Timeframe:           payload.Timeframe,
		SequenceNumber:      payload.SequenceNumber,
		CandleTime:          payload.CandleTime,
		ReportedTradingDate: payload.TradingDate,
		SessionPhase:        market.SessionPhase(payload.SessionPhase),
		Open:                payload.Open,
		High:                payload.High,
		Low:                 payload.Low,
		Close:               payload.Close,
		Volume:              payload.Volume,
		IsWarmup:            payload.IsWarmup,
	}
}
