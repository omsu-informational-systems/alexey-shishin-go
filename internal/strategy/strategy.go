package strategy

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type Decision struct {
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	Metadata          map[string]any
}

type Strategy interface {
	Decide(candle events.CandleClosedPayload) Decision
}

type Clock interface {
	Now() time.Time
}

type ClockFunc func() time.Time

func (f ClockFunc) Now() time.Time {
	return f()
}
