package messaging

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
)

func CheckRecommendationEnvelope(
	env *events.Envelope,
	payload *recommendationevents.RecommendationCreatedPayload,
	registered *identity.Identity,
) error {
	return validateRecommendationEnvelope(env, payload, registered)
}
