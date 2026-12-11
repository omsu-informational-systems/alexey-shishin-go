package market

import (
	"context"
	"log/slog"
	"time"

	domain "github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
)

type (
	Candle       = domain.Candle
	CandleClosed = domain.CandleClosed
	CandleParams = domain.CandleParams
	Instrument   = domain.Instrument
	OHLC         = domain.OHLC
	SeriesKey    = domain.SeriesKey
	SessionPhase = domain.SessionPhase
)

const (
	SessionPhaseOutsideMainSession = domain.SessionPhaseOutsideMainSession
	SessionPhaseMainSessionWarmup  = domain.SessionPhaseMainSessionWarmup
	SessionPhaseMainSession        = domain.SessionPhaseMainSession
	SessionPhaseFlatten            = domain.SessionPhaseFlatten
)

func NewCandle(params CandleParams) (Candle, error) {
	return domain.NewCandle(params)
}

func NewCandleClosed(eventID, correlationID string, occurredAt time.Time, candle Candle) CandleClosed {
	return domain.NewCandleClosed(eventID, correlationID, occurredAt, candle)
}

func SeriesKeyOf(candle Candle) SeriesKey {
	return domain.SeriesKeyOf(candle)
}

type CandleHandler interface {
	HandleCandle(ctx context.Context, cc CandleClosed) error
}

type CandleStats interface {
	CandleHandler
	RestoreLastProcessedSequenceNumber(seq int64)
	ProcessedCandles() int
	LastProcessedSequenceNumber() *int
	TrackedInstruments() int
}

type Config struct {
	CandleTopic string
}

type Deps struct {
	Logger *slog.Logger
	Opener broker.ConsumerOpener
	Fatal  func(message string, err error)
}
