package strategy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

type Handler struct {
	Strategy  Strategy
	Publisher RecommendationPublisher
	Clock     Clock
	Identity  account.Identity
	Topic     string
	Logger    *slog.Logger
	Journal   processingJournal

	published int64
}

func (h *Handler) log() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}

	return slog.Default()
}

func (h *Handler) clockNow() time.Time {
	if h.Clock != nil {
		return h.Clock.Now()
	}

	return time.Now()
}

func (h *Handler) journal() journalProtocol {
	if h.Journal == nil {
		return noJournal{}
	}

	return durableJournal{h.Journal}
}

func (h *Handler) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	journal := h.journal()

	prior, err := journal.Prior(ctx, cc)
	if err != nil {
		return fmt.Errorf("strategy: journal prior: %w", err)
	}

	switch prior.Status {
	case PriorObserved, PriorPublished:
		h.logAlreadyProcessed(cc)

		return nil
	case PriorPending:
		return h.republish(ctx, journal, cc, prior.Recommendation)
	case PriorNone:
	}

	return h.processNewCandle(ctx, journal, cc)
}

func (h *Handler) processNewCandle(ctx context.Context, journal journalProtocol, cc market.CandleClosed) error {
	start := h.clockNow()
	decision := h.Strategy.Advance(cc.Candle())

	recommendation, err := h.buildRecommendation(cc, decision, start)
	if err != nil {
		return fmt.Errorf("strategy: build recommendation: %w", err)
	}

	segmentCtx, cancel := journal.segmentContext(ctx)
	defer cancel()

	if err := journal.Record(segmentCtx, cc, recommendation); err != nil {
		if errors.Is(err, ErrAlreadyRecorded) {
			h.logAlreadyProcessed(cc)

			return nil
		}

		return fmt.Errorf("strategy: journal record: %w", err)
	}

	if err := h.publish(segmentCtx, journal, cc, recommendation); err != nil {
		return err
	}

	h.logPublished(cc, string(decision.Signal()))

	return nil
}

func (h *Handler) republish(
	ctx context.Context,
	journal journalProtocol,
	cc market.CandleClosed,
	stored Recommendation,
) error {
	segmentCtx, cancel := journal.segmentContext(ctx)
	defer cancel()

	if err := h.publish(segmentCtx, journal, cc, stored); err != nil {
		return err
	}

	h.logPublished(cc, string(stored.Decision().Signal()))

	return nil
}

func (h *Handler) publish(
	ctx context.Context,
	journal journalProtocol,
	cc market.CandleClosed,
	recommendation Recommendation,
) error {
	if err := h.Publisher.Publish(ctx, h.Topic, cc.EventID(), recommendation); err != nil {
		h.log().Error("recommendation publish failed",
			"eventId", cc.EventID(),
			"correlationId", cc.CorrelationID(),
			"error", err.Error(),
		)

		return fmt.Errorf("strategy: produce recommendation: %w", err)
	}

	atomic.AddInt64(&h.published, 1)
	h.markPublished(ctx, journal, cc.EventID())

	return nil
}

func (h *Handler) markPublished(ctx context.Context, journal journalProtocol, eventID string) {
	if err := journal.MarkPublished(ctx, eventID); err != nil {
		h.log().Warn("recommendation publication mark failed",
			"eventId", eventID,
			"error", err.Error(),
		)
	}
}

func (h *Handler) buildRecommendation(
	cc market.CandleClosed,
	decision Decision,
	start time.Time,
) (Recommendation, error) {
	candle := cc.Candle()
	recommendationID := deterministicID(cc.EventID(), h.Identity.AccountID(), h.Identity.StrategyID(), "recommendation")
	eventID := deterministicID(cc.EventID(), h.Identity.AccountID(), h.Identity.StrategyID(), "event")

	processingTime := h.clockNow().Sub(start)
	if processingTime < 0 {
		processingTime = 0
	}

	occurredAt := h.clockNow().UTC()

	return NewRecommendation(RecommendationSpec{
		ID:             recommendationID,
		EventID:        eventID,
		SourceEventID:  cc.EventID(),
		CorrelationID:  cc.CorrelationID(),
		OccurredAt:     occurredAt,
		ProcessingTime: processingTime,
		RunID:          candle.RunID(),
		Ticker:         candle.Instrument().Ticker,
		SequenceNumber: candle.SequenceNumber(),
		AccountID:      h.Identity.AccountID(),
		StrategyID:     h.Identity.StrategyID(),
		GroupID:        h.Identity.GroupID(),
		Producer:       h.Identity.ServiceName(),
		Decision:       decision,
	})
}

func (h *Handler) logAlreadyProcessed(cc market.CandleClosed) {
	candle := cc.Candle()
	h.log().Info("candle already processed",
		"eventId", cc.EventID(),
		"runId", candle.RunID(),
		"ticker", candle.Instrument().Ticker,
		"sequenceNumber", candle.SequenceNumber(),
	)
}

func (h *Handler) logPublished(cc market.CandleClosed, signal string) {
	candle := cc.Candle()

	candleAgeMs := h.clockNow().Sub(cc.OccurredAt()).Milliseconds()
	if candleAgeMs < 0 {
		candleAgeMs = 0
	}

	h.log().Info("recommendation published",
		"eventId", cc.EventID(),
		"correlationId", cc.CorrelationID(),
		"runId", candle.RunID(),
		"ticker", candle.Instrument().Ticker,
		"sequenceNumber", candle.SequenceNumber(),
		"signal", signal,
		"candleAgeMs", candleAgeMs,
	)
}

func (h *Handler) PublishedRecommendations() int {
	return int(atomic.LoadInt64(&h.published))
}
