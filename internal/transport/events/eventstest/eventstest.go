package eventstest

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
)

func NewEnvelope(eventType, correlationID, producer string, causationID *string, payload any) events.Envelope {
	factory := events.EnvelopeFactory{Clock: systemClock{}, IDs: ids.SystemSource{}}

	return factory.New(eventType, correlationID, producer, causationID, payload)
}

type systemClock struct{}

func (systemClock) Now() time.Time {
	return time.Now()
}
