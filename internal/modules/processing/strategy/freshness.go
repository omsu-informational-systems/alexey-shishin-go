package strategy

import (
	"context"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

type candleHandler interface {
	HandleCandle(ctx context.Context, cc market.CandleClosed) error
}

type FreshnessGuard struct {
	Next    candleHandler
	MaxAge  time.Duration
	Clock   Clock
	Logger  *slog.Logger
	OnStale candleHandler
}

func (g *FreshnessGuard) log() *slog.Logger {
	if g.Logger != nil {
		return g.Logger
	}

	return slog.Default()
}

func (g *FreshnessGuard) clockNow() time.Time {
	if g.Clock != nil {
		return g.Clock.Now()
	}

	return time.Now()
}

func (g *FreshnessGuard) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	if g.MaxAge <= 0 {
		return g.Next.HandleCandle(ctx, cc)
	}

	age := g.clockNow().Sub(cc.OccurredAt())
	if age <= g.MaxAge {
		return g.Next.HandleCandle(ctx, cc)
	}

	candle := cc.Candle()
	g.log().Warn("stale candle, recommendation skipped",
		"eventId", cc.EventID(),
		"correlationId", cc.CorrelationID(),
		"runId", candle.RunID(),
		"ticker", candle.Instrument().Ticker,
		"sequenceNumber", candle.SequenceNumber(),
		"candleAgeMs", age.Milliseconds(),
		"maxCandleAgeMs", g.MaxAge.Milliseconds(),
	)

	if g.OnStale != nil {
		return g.OnStale.HandleCandle(ctx, cc)
	}

	return nil
}
