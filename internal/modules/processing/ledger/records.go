package ledger

import (
	"errors"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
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
	GroupID        string
	Ticker         string
	FIGI           string
	Currency       string
	LotSize        int
	Timeframe      string
	SequenceNumber int64
	CandleTime     time.Time
	TradingDate    string
	SessionPhase   string
	Open           string
	High           string
	Low            string
	Close          string
	Volume         int64
	IsWarmup       bool
	Disposition    string
}

type RecommendationRecord struct {
	RecommendationID  string
	EventID           string
	SourceEventID     string
	CorrelationID     string
	CausationID       string
	OccurredAt        time.Time
	ProcessingTime    time.Duration
	Producer          string
	AccountID         string
	StrategyID        string
	GroupID           string
	RunID             string
	Ticker            string
	SequenceNumber    int64
	Signal            string
	Confidence        float64
	SuggestedQuantity int
	DataQuality       string
	Reason            string
	Metadata          map[string]any
}

type State = strategy.State

type StateRecord struct {
	Key                market.SeriesKey
	Strategy           string
	State              State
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
	Disposition    string
	Recommendation RecommendationRecord
	Published      bool
}

type SequenceLookup struct {
	Value int64
	Found bool
}

func seriesKeyOf(candle *market.Candle) market.SeriesKey {
	return market.SeriesKey{RunID: candle.RunID(), Ticker: candle.Instrument().Ticker}
}
