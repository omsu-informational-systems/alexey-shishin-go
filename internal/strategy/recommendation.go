package strategy

import (
	"context"
	"errors"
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

func (h *Handler) HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	journal := h.journal()

	prior, err := journal.Prior(ctx, env, payload)
	if err != nil {
		return fmt.Errorf("strategy: journal prior: %w", err)
	}

	switch prior.Status {
	case PriorObserved, PriorPublished:
		h.logAlreadyProcessed(env, payload)
		return nil
	case PriorPending:
		return h.republish(ctx, journal, env, payload, prior.Recommendation)
	}

	start := h.clockNow()
	decision := h.Strategy.Decide(payload)
	envelope := h.buildEnvelope(env, payload, decision, start)

	segmentCtx, cancel := journal.segmentContext(ctx)
	defer cancel()

	if err := journal.Record(segmentCtx, env, payload, envelope); err != nil {
		if errors.Is(err, ErrAlreadyRecorded) {
			h.logAlreadyProcessed(env, payload)
			return nil
		}
		return fmt.Errorf("strategy: journal record: %w", err)
	}

	if err := h.publish(segmentCtx, journal, env, envelope); err != nil {
		return err
	}

	h.logPublished(env, payload, decision.Signal)
	return nil
}

func (h *Handler) republish(ctx context.Context, journal journalProtocol, env events.Envelope, payload events.CandleClosedPayload, stored events.Envelope) error {
	envelope, err := h.withSecretKey(stored)
	if err != nil {
		return fmt.Errorf("strategy: restore stored recommendation: %w", err)
	}

	segmentCtx, cancel := journal.segmentContext(ctx)
	defer cancel()

	if err := h.publish(segmentCtx, journal, env, envelope); err != nil {
		return err
	}

	h.logPublished(env, payload, signalOf(envelope))
	return nil
}

func (h *Handler) publish(ctx context.Context, journal journalProtocol, env events.Envelope, envelope events.Envelope) error {
	if err := h.Publisher.Produce(ctx, h.Topic, env.EventID, envelope); err != nil {
		h.log().Error("recommendation publish failed",
			"eventId", env.EventID,
			"correlationId", env.CorrelationID,
			"error", err.Error(),
		)
		return fmt.Errorf("strategy: produce recommendation: %w", err)
	}

	atomic.AddInt64(&h.published, 1)
	h.markPublished(ctx, journal, env)
	return nil
}

func (h *Handler) markPublished(ctx context.Context, journal journalProtocol, env events.Envelope) {
	if err := journal.MarkPublished(ctx, env.EventID); err != nil {
		h.log().Warn("recommendation publication mark failed",
			"eventId", env.EventID,
			"correlationId", env.CorrelationID,
			"error", err.Error(),
		)
	}
}

func (h *Handler) buildEnvelope(env events.Envelope, payload events.CandleClosedPayload, decision Decision, start time.Time) events.Envelope {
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
	return events.Envelope{
		EventID:       eventID,
		EventType:     events.EventTypeRecommendationCreated,
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    h.clockNow().UTC(),
		CorrelationID: env.CorrelationID,
		CausationID:   &causationID,
		Producer:      h.Identity.ServiceName,
		Payload:       recPayload,
	}
}

func (h *Handler) withSecretKey(stored events.Envelope) (events.Envelope, error) {
	var payload events.RecommendationCreatedPayload
	if err := stored.DecodePayload(&payload); err != nil {
		return events.Envelope{}, err
	}
	payload.SecretKey = h.Identity.SecretKey
	stored.Payload = payload
	return stored, nil
}

func signalOf(envelope events.Envelope) string {
	payload, ok := envelope.Payload.(events.RecommendationCreatedPayload)
	if !ok {
		return ""
	}
	return payload.Signal
}

func (h *Handler) logAlreadyProcessed(env events.Envelope, payload events.CandleClosedPayload) {
	h.log().Info("candle already processed",
		"eventId", env.EventID,
		"runId", payload.RunID,
		"ticker", payload.Instrument.Ticker,
		"sequenceNumber", payload.SequenceNumber,
	)
}

func (h *Handler) logPublished(env events.Envelope, payload events.CandleClosedPayload, signal string) {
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
		"signal", signal,
		"candleAgeMs", candleAgeMs,
	)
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
