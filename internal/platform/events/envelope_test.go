package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type samplePayload struct {
	RunID          string `json:"runId"`
	Ticker         string `json:"ticker"`
	SequenceNumber int64  `json:"sequenceNumber"`
	Open           string `json:"open"`
	High           string `json:"high"`
	Low            string `json:"low"`
	Close          string `json:"close"`
	Volume         int64  `json:"volume"`
}

type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

type fixedIDSource struct{ id string }

func (s fixedIDSource) NewID() string { return s.id }

func testEnvelopeFactory(id string, at time.Time) events.EnvelopeFactory {
	return events.EnvelopeFactory{Clock: fixedClock{at: at}, IDs: fixedIDSource{id: id}}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	t.Parallel()

	causationID := "cause-123"
	payload := samplePayload{
		RunID:          "run-1",
		Ticker:         "SBER",
		SequenceNumber: 42,
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}

	factory := testEnvelopeFactory("event-1", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	original := factory.New("market.candle.closed", "corr-1", "vwap-reversion", &causationID, payload)

	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	var decoded events.Envelope
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}

	if decoded.EventID != original.EventID {
		t.Fatalf("eventId mismatch: got %q, want %q", decoded.EventID, original.EventID)
	}

	if decoded.EventType != "market.candle.closed" {
		t.Fatalf("unexpected eventType: %q", decoded.EventType)
	}

	if decoded.SchemaVersion != events.SchemaVersion {
		t.Fatalf("unexpected schemaVersion: %q", decoded.SchemaVersion)
	}

	if decoded.CausationID == nil || *decoded.CausationID != causationID {
		t.Fatalf("unexpected causationId: %v", decoded.CausationID)
	}

	var decodedPayload samplePayload
	if err := decoded.DecodePayload(&decodedPayload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	if decodedPayload != payload {
		t.Fatalf("payload mismatch: got %+v, want %+v", decodedPayload, payload)
	}
}

func TestEnvelopeCausationIDSerializedAsNullWhenNil(t *testing.T) {
	t.Parallel()

	factory := testEnvelopeFactory("event-2", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	e := factory.New("account.registration.request", "corr-2", "vwap-reversion", nil, samplePayload{})

	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	var asMap map[string]any
	if err := json.Unmarshal(raw, &asMap); err != nil {
		t.Fatalf("unmarshal to map: %v", err)
	}

	value, present := asMap["causationId"]
	if !present {
		t.Fatalf("expected causationId to be present as null, got keys %v", asMap)
	}

	if value != nil {
		t.Fatalf("expected causationId to be null, got %v", value)
	}
}

func TestEnvelopeFactoryBuildsEnvelopeFromInjectedClockAndIDs(t *testing.T) {
	t.Parallel()

	causationID := "cause-9"
	at := time.Date(2026, 5, 4, 3, 2, 1, 0, time.UTC)
	factory := testEnvelopeFactory("event-9", at)

	got := factory.New("market.candle.closed", "corr-9", "vwap-reversion", &causationID, "payload-9")

	want := events.Envelope{
		EventID:       "event-9",
		EventType:     "market.candle.closed",
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    at,
		CorrelationID: "corr-9",
		CausationID:   &causationID,
		Producer:      "vwap-reversion",
		Payload:       "payload-9",
	}

	if got.EventID != want.EventID || got.EventType != want.EventType || got.SchemaVersion != want.SchemaVersion ||
		!got.OccurredAt.Equal(want.OccurredAt) || got.CorrelationID != want.CorrelationID ||
		*got.CausationID != *want.CausationID || got.Producer != want.Producer || got.Payload != want.Payload {
		t.Fatalf("envelope mismatch: got %+v, want %+v", got, want)
	}
}

func TestEnvelopeFactoryNormalizesOccurredAtToUTC(t *testing.T) {
	t.Parallel()

	loc := time.FixedZone("UTC+3", 3*60*60)
	local := time.Date(2026, 5, 4, 6, 2, 1, 0, loc)
	factory := testEnvelopeFactory("event-10", local)

	got := factory.New("market.candle.closed", "corr-10", "vwap-reversion", nil, nil)

	if got.OccurredAt.Location() != time.UTC {
		t.Fatalf("expected OccurredAt location UTC, got %v", got.OccurredAt.Location())
	}

	if !got.OccurredAt.Equal(local) {
		t.Fatalf("expected OccurredAt to represent the same instant, got %v want %v", got.OccurredAt, local)
	}
}
