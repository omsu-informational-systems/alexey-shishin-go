package ledger

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

var (
	ErrAlreadyRecorded = strategy.ErrAlreadyRecorded
	ErrUnavailable     = errors.New("ledger: storage unavailable")
)

const (
	DispositionDecided  = "DECIDED"
	DispositionObserved = "OBSERVED"
)

type CandleRecord struct {
	SourceEventID  string
	CorrelationID  string
	OccurredAt     time.Time
	RunID          string
	Ticker         string
	SequenceNumber int64
	CandleTime     time.Time
	TradingDate    string
	SessionPhase   string
	Payload        json.RawMessage
	Disposition    string
}

type RecommendationRecord struct {
	RecommendationID  string
	EventID           string
	SourceEventID     string
	RunID             string
	Ticker            string
	SequenceNumber    int64
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	Envelope          json.RawMessage
}

type StateRecord struct {
	Key                strategy.SeriesKey
	Strategy           string
	State              json.RawMessage
	LastSequenceNumber int64
	LastSourceEventID  string
}

type DecisionRecord struct {
	Candle         CandleRecord
	Recommendation RecommendationRecord
	State          StateRecord
}

type ObservationRecord struct {
	Candle CandleRecord
	State  StateRecord
}

type Processed struct {
	Disposition string
	Envelope    json.RawMessage
	Published   bool
}

func seriesKeyOf(payload events.CandleClosedPayload) strategy.SeriesKey {
	return strategy.SeriesKey{RunID: payload.RunID, Ticker: payload.Instrument.Ticker}
}
