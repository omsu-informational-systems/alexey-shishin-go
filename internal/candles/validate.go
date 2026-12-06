package candles

import (
	"strings"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type InvalidMessageError struct {
	Problems []string
}

func (e *InvalidMessageError) Error() string {
	return "candles: invalid candle message: " + strings.Join(e.Problems, "; ")
}

func validateCandleEnvelope(env events.Envelope) error {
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
		return &InvalidMessageError{Problems: problems}
	}
	return nil
}

func validateCandlePayload(payload events.CandleClosedPayload) error {
	var problems []string

	if payload.RunID == "" {
		problems = append(problems, "missing runId")
	}
	if payload.Instrument.Ticker == "" {
		problems = append(problems, "missing instrument.ticker")
	}
	if payload.SequenceNumber < 0 {
		problems = append(problems, "negative sequenceNumber")
	}
	if payload.CandleTime.IsZero() {
		problems = append(problems, "missing candleTime")
	}
	if payload.Open == "" {
		problems = append(problems, "missing open")
	}
	if payload.High == "" {
		problems = append(problems, "missing high")
	}
	if payload.Low == "" {
		problems = append(problems, "missing low")
	}
	if payload.Close == "" {
		problems = append(problems, "missing close")
	}
	if payload.Volume < 0 {
		problems = append(problems, "negative volume")
	}

	if len(problems) > 0 {
		return &InvalidMessageError{Problems: problems}
	}
	return nil
}
