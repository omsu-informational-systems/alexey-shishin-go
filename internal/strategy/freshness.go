package strategy

import (
	"context"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type candleHandler interface {
	HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error
}

type staleObserver interface {
	Observe(payload events.CandleClosedPayload)
}

type FreshnessGuard struct {
	Next    candleHandler
	MaxAge  time.Duration
	Clock   Clock
	Logger  *slog.Logger
	OnStale staleObserver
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

func (g *FreshnessGuard) HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	if g.MaxAge <= 0 {
		return g.Next.HandleCandle(ctx, env, payload)
	}

	age := g.clockNow().Sub(env.OccurredAt)
	if age <= g.MaxAge {
		return g.Next.HandleCandle(ctx, env, payload)
	}

	g.log().Warn("stale candle, recommendation skipped",
		"eventId", env.EventID,
		"correlationId", env.CorrelationID,
		"runId", payload.RunID,
		"ticker", payload.Instrument.Ticker,
		"sequenceNumber", payload.SequenceNumber,
		"candleAgeMs", age.Milliseconds(),
		"maxCandleAgeMs", g.MaxAge.Milliseconds(),
	)
	if g.OnStale != nil {
		g.OnStale.Observe(payload)
	}
	return nil
}
