package events

import (
	"encoding/json"
	"fmt"
	"time"
)

const SchemaVersion = "1.0"

type Envelope struct {
	EventID       string    `json:"eventId"`
	EventType     string    `json:"eventType"`
	SchemaVersion string    `json:"schemaVersion"`
	OccurredAt    time.Time `json:"occurredAt"`
	CorrelationID string    `json:"correlationId"`
	CausationID   *string   `json:"causationId"`
	Producer      string    `json:"producer"`
	Payload       any       `json:"payload"`
}

type Clock interface {
	Now() time.Time
}

type IDSource interface {
	NewID() string
}

type EnvelopeFactory struct {
	Clock Clock
	IDs   IDSource
}

func (f EnvelopeFactory) New(eventType, correlationID, producer string, causationID *string, payload any) Envelope {
	return Envelope{
		EventID:       f.IDs.NewID(),
		EventType:     eventType,
		SchemaVersion: SchemaVersion,
		OccurredAt:    f.Clock.Now().UTC(),
		CorrelationID: correlationID,
		CausationID:   causationID,
		Producer:      producer,
		Payload:       payload,
	}
}

func (e Envelope) DecodePayload(v any) error {
	raw, err := json.Marshal(e.Payload)
	if err != nil {
		return fmt.Errorf("events: re-marshal payload: %w", err)
	}

	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("events: decode payload: %w", err)
	}

	return nil
}
