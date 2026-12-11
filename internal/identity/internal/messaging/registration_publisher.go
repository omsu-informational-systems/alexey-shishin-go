package messaging

import (
	"context"
	"errors"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type rawRequestProducer interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type registrationEnvelopeFactory interface {
	New(eventType, correlationID, producer string, causationID *string, payload any) events.Envelope
}

type RegistrationPublisher struct {
	Producer  rawRequestProducer
	Envelopes registrationEnvelopeFactory
}

func NewRegistrationPublisher(
	producer rawRequestProducer, envelopes registrationEnvelopeFactory,
) (*RegistrationPublisher, error) {
	if producer == nil {
		return nil, errors.New("messaging: registration publisher requires a producer")
	}

	if envelopes == nil {
		return nil, errors.New("messaging: registration publisher requires an envelope factory")
	}

	return &RegistrationPublisher{Producer: producer, Envelopes: envelopes}, nil
}

func (p *RegistrationPublisher) Publish(
	ctx context.Context,
	topic, key, correlationID string,
	request registration.RegistrationRequest,
) (string, error) {
	payload := registrationevents.RegistrationRequestPayload{
		SecretKey:    request.SecretKey,
		AccountID:    request.AccountID,
		AccountName:  request.AccountName,
		GroupID:      request.GroupID,
		StrategyID:   request.StrategyID,
		StrategyName: request.StrategyName,
		ServiceName:  request.ServiceName,
		Description:  request.Description,
	}

	envelope := p.Envelopes.New(
		registration.EventTypeRegistrationRequest, correlationID, request.ServiceName, nil, payload,
	)
	if err := p.Producer.Produce(ctx, topic, key, envelope); err != nil {
		return "", err
	}

	return envelope.EventID, nil
}
