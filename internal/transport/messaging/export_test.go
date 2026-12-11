package messaging

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/events/recommendationevents"
)

const EventTypeCandleClosed = eventTypeCandleClosed

func (s *CandleSource) DecodeMessage(msg *broker.Message) candles.Delivery {
	return s.decode(msg)
}

func CheckRecommendationEnvelope(
	env *events.Envelope,
	payload *recommendationevents.RecommendationCreatedPayload,
	identity *account.Identity,
) error {
	return validateRecommendationEnvelope(env, payload, identity)
}
