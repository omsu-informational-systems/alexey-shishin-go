package strategy

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type publisher interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type Handler struct {
	Strategy  Strategy
	Publisher publisher
	Clock     Clock
	Identity  account.Identity
	Topic     string
	Logger    *slog.Logger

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

func (h *Handler) HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	start := h.clockNow()
	decision := h.Strategy.Decide(payload)

	recommendationID := deterministicID(env.EventID, h.Identity.AccountID, h.Identity.StrategyID, "recommendation")
	eventID := deterministicID(env.EventID, h.Identity.AccountID, h.Identity.StrategyID, "event")

	recPayload := events.RecommendationCreatedPayload{
		RecommendationID:  recommendationID,
		SourceEventID:     env.EventID,
		RunID:             payload.RunID,
		SequenceNumber:    payload.SequenceNumber,
		Instrument:        payload.Instrument.Ticker,
		SecretKey:         h.Identity.SecretKey,
		StrategyID:        h.Identity.StrategyID,
		AccountID:         h.Identity.AccountID,
		GroupID:           h.Identity.GroupID,
		Signal:            decision.Signal,
		Confidence:        decision.Confidence,
		SuggestedQuantity: decision.SuggestedQuantity,
		DataQuality:       decision.DataQuality,
		Reason:            decision.Reason,
		Metadata:          metadataOrEmpty(decision.Metadata),
	}

	processingTimeMs := h.clockNow().Sub(start).Milliseconds()
	if processingTimeMs < 0 {
		processingTimeMs = 0
	}
	recPayload.ProcessingTimeMs = processingTimeMs

	causationID := env.EventID
	envelope := events.Envelope{
		EventID:       eventID,
		EventType:     events.EventTypeRecommendationCreated,
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    h.clockNow().UTC(),
		CorrelationID: env.CorrelationID,
		CausationID:   &causationID,
		Producer:      h.Identity.ServiceName,
		Payload:       recPayload,
	}

	if err := h.Publisher.Produce(ctx, h.Topic, env.EventID, envelope); err != nil {
		h.log().Error("recommendation publish failed",
			"eventId", env.EventID,
			"correlationId", env.CorrelationID,
			"error", err.Error(),
		)
		return fmt.Errorf("strategy: produce recommendation: %w", err)
	}

	atomic.AddInt64(&h.published, 1)

	candleAgeMs := h.clockNow().Sub(env.OccurredAt).Milliseconds()
	if candleAgeMs < 0 {
		candleAgeMs = 0
	}

	h.log().Info("recommendation published",
		"eventId", env.EventID,
		"correlationId", env.CorrelationID,
		"runId", payload.RunID,
		"ticker", payload.Instrument.Ticker,
		"sequenceNumber", payload.SequenceNumber,
		"signal", decision.Signal,
		"candleAgeMs", candleAgeMs,
	)
	return nil
}

func metadataOrEmpty(metadata map[string]any) map[string]any {
	if metadata == nil {
		return map[string]any{}
	}
	return metadata
}

func (h *Handler) PublishedRecommendations() int {
	return int(atomic.LoadInt64(&h.published))
}
