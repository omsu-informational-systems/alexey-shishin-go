package market

import "time"

type CandleClosed struct {
	eventID       string
	correlationID string
	occurredAt    time.Time
	candle        Candle
}

func NewCandleClosed(eventID, correlationID string, occurredAt time.Time, candle Candle) CandleClosed {
	return CandleClosed{
		eventID:       eventID,
		correlationID: correlationID,
		occurredAt:    occurredAt,
		candle:        candle,
	}
}

func (c CandleClosed) EventID() string {
	return c.eventID
}

func (c CandleClosed) CorrelationID() string {
	return c.correlationID
}

func (c CandleClosed) OccurredAt() time.Time {
	return c.occurredAt
}

func (c CandleClosed) Candle() Candle {
	return c.candle
}
