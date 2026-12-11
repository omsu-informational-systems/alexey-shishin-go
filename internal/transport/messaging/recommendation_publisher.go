package messaging

import (
	"context"
	"errors"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events/recommendationevents"
)

type rawRecommendationProducer interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type RecommendationPublisher struct {
	Producer rawRecommendationProducer
	Identity account.Identity
}

func NewRecommendationPublisher(
	producer rawRecommendationProducer,
	identity account.Identity,
) (*RecommendationPublisher, error) {
	if producer == nil {
		return nil, errors.New("messaging: recommendation publisher requires a producer")
	}

	return &RecommendationPublisher{Producer: producer, Identity: identity}, nil
}

func (p *RecommendationPublisher) Publish(
	ctx context.Context,
	topic, key string,
	recommendation strategy.Recommendation,
) error {
	payload := p.payloadOf(&recommendation, recommendation.Decision())
	envelope := p.envelopeOf(&recommendation, payload)

	if err := validateRecommendationEnvelope(&envelope, &payload, &p.Identity); err != nil {
		return err
	}

	return p.Producer.Produce(ctx, topic, key, envelope)
}

func (*RecommendationPublisher) envelopeOf(
	r *strategy.Recommendation, payload recommendationevents.RecommendationCreatedPayload,
) events.Envelope {
	causationID := r.CausationID()

	return events.Envelope{
		EventID:       r.EventID(),
		EventType:     recommendationevents.EventTypeRecommendationCreated,
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    r.OccurredAt(),
		CorrelationID: r.CorrelationID(),
		CausationID:   &causationID,
		Producer:      r.Producer(),
		Payload:       payload,
	}
}

func (p *RecommendationPublisher) payloadOf(
	r *strategy.Recommendation, decision strategy.Decision,
) recommendationevents.RecommendationCreatedPayload {
	return recommendationevents.RecommendationCreatedPayload{
		RecommendationID:  r.ID(),
		SourceEventID:     r.SourceEventID(),
		RunID:             r.RunID(),
		SequenceNumber:    r.SequenceNumber(),
		Instrument:        r.Ticker(),
		SecretKey:         p.Identity.SecretKey(),
		StrategyID:        r.StrategyID(),
		AccountID:         r.AccountID(),
		GroupID:           r.GroupID(),
		Signal:            string(decision.Signal()),
		Confidence:        decision.Confidence(),
		SuggestedQuantity: decision.SuggestedQuantity(),
		DataQuality:       string(decision.DataQuality()),
		Reason:            decision.Reason(),
		ProcessingTimeMs:  r.ProcessingTime().Milliseconds(),
		Metadata:          metadataOrEmpty(decision.Metadata()),
	}
}

func metadataOrEmpty(metadata map[string]any) map[string]any {
	if metadata == nil {
		return map[string]any{}
	}

	return metadata
}
