package candles

import (
	"errors"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

func validCandleEnvelope() events.Envelope {
	return events.NewEnvelope(eventTypeCandleClosed, "corr-1", "platform", nil, validCandlePayload())
}

func validCandlePayload() events.CandleClosedPayload {
	return events.CandleClosedPayload{
		RunID:          "run-1",
		Instrument:     events.Instrument{Ticker: "SBER"},
		SequenceNumber: 1,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}
}

func TestValidateCandleEnvelopeAcceptsValidEnvelope(t *testing.T) {
	if err := validateCandleEnvelope(validCandleEnvelope()); err != nil {
		t.Fatalf("expected valid envelope, got %v", err)
	}
}

func TestValidateCandleEnvelopeRejectsEachInvalidFieldSeparately(t *testing.T) {
	cases := map[string]func(*events.Envelope){
		"missing eventId":       func(e *events.Envelope) { e.EventID = "" },
		"wrong eventType":       func(e *events.Envelope) { e.EventType = "market.candle.opened" },
		"empty eventType":       func(e *events.Envelope) { e.EventType = "" },
		"missing schemaVersion": func(e *events.Envelope) { e.SchemaVersion = "" },
		"missing occurredAt":    func(e *events.Envelope) { e.OccurredAt = time.Time{} },
		"missing correlationId": func(e *events.Envelope) { e.CorrelationID = "" },
		"missing producer":      func(e *events.Envelope) { e.Producer = "" },
		"missing payload":       func(e *events.Envelope) { e.Payload = nil },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			env := validCandleEnvelope()
			mutate(&env)

			err := validateCandleEnvelope(env)

			var invalid *InvalidMessageError
			if !errors.As(err, &invalid) {
				t.Fatalf("expected *InvalidMessageError for %s, got %v", name, err)
			}
			if len(invalid.Problems) != 1 {
				t.Fatalf("expected exactly one problem for %s, got %v", name, invalid.Problems)
			}
		})
	}
}

func TestValidateCandleEnvelopeReportsAllProblemsAtOnce(t *testing.T) {
	env := validCandleEnvelope()
	env.EventID = ""
	env.Producer = ""

	var invalid *InvalidMessageError
	if err := validateCandleEnvelope(env); !errors.As(err, &invalid) {
		t.Fatalf("expected *InvalidMessageError, got %v", err)
	}
	if len(invalid.Problems) != 2 {
		t.Fatalf("expected two problems, got %v", invalid.Problems)
	}
}

func TestValidateCandlePayloadAcceptsValidPayload(t *testing.T) {
	if err := validateCandlePayload(validCandlePayload()); err != nil {
		t.Fatalf("expected valid payload, got %v", err)
	}
}

func TestValidateCandlePayloadRejectsEachInvalidFieldSeparately(t *testing.T) {
	cases := map[string]func(*events.CandleClosedPayload){
		"missing runId":           func(p *events.CandleClosedPayload) { p.RunID = "" },
		"missing ticker":          func(p *events.CandleClosedPayload) { p.Instrument.Ticker = "" },
		"negative sequenceNumber": func(p *events.CandleClosedPayload) { p.SequenceNumber = -1 },
		"missing candleTime":      func(p *events.CandleClosedPayload) { p.CandleTime = time.Time{} },
		"missing open":            func(p *events.CandleClosedPayload) { p.Open = "" },
		"missing high":            func(p *events.CandleClosedPayload) { p.High = "" },
		"missing low":             func(p *events.CandleClosedPayload) { p.Low = "" },
		"missing close":           func(p *events.CandleClosedPayload) { p.Close = "" },
		"negative volume":         func(p *events.CandleClosedPayload) { p.Volume = -1 },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			payload := validCandlePayload()
			mutate(&payload)

			err := validateCandlePayload(payload)

			var invalid *InvalidMessageError
			if !errors.As(err, &invalid) {
				t.Fatalf("expected *InvalidMessageError for %s, got %v", name, err)
			}
			if len(invalid.Problems) != 1 {
				t.Fatalf("expected exactly one problem for %s, got %v", name, invalid.Problems)
			}
		})
	}
}

func TestValidateCandlePayloadAcceptsZeroSequenceNumberAndZeroVolume(t *testing.T) {
	payload := validCandlePayload()
	payload.SequenceNumber = 0
	payload.Volume = 0

	if err := validateCandlePayload(payload); err != nil {
		t.Fatalf("expected zero sequenceNumber and zero volume to be valid, got %v", err)
	}
}
