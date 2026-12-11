package messaging

import (
	"encoding/json"
	"math"
	"strings"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

type InvalidRecommendationError struct {
	Problems []string
}

func (e *InvalidRecommendationError) Error() string {
	return "messaging: invalid recommendation: " + strings.Join(e.Problems, "; ")
}

type problemList []string

func (p *problemList) require(ok bool, problem string) {
	if !ok {
		*p = append(*p, problem)
	}
}

func (p *problemList) addAll(more problemList) {
	*p = append(*p, more...)
}

func validateRecommendationEnvelope(
	env *events.Envelope,
	payload *recommendationevents.RecommendationCreatedPayload,
	registered *identity.Identity,
) error {
	var problems problemList

	problems.addAll(envelopeProblems(env, payload))
	problems.addAll(identityProblems(env, payload, registered))
	problems.addAll(requiredPayloadFieldProblems(payload))
	problems.addAll(signalProblems(payload))
	problems.addAll(metadataProblems(payload))

	if len(problems) > 0 {
		return &InvalidRecommendationError{Problems: problems}
	}

	return nil
}

func envelopeProblems(
	env *events.Envelope, payload *recommendationevents.RecommendationCreatedPayload,
) problemList {
	var problems problemList

	problems.require(env.EventID != "", "eventId: missing")
	problems.require(
		env.EventType == recommendationevents.EventTypeRecommendationCreated,
		"eventType: must be "+recommendationevents.EventTypeRecommendationCreated,
	)
	problems.require(env.SchemaVersion == events.SchemaVersion, "schemaVersion: must be "+events.SchemaVersion)
	problems.require(!env.OccurredAt.IsZero(), "occurredAt: missing")
	problems.require(env.CorrelationID != "", "correlationId: missing")
	problems.require(
		env.CausationID != nil && *env.CausationID == payload.SourceEventID,
		"causationId: must equal payload.sourceEventId",
	)

	return problems
}

func identityProblems(
	env *events.Envelope,
	payload *recommendationevents.RecommendationCreatedPayload,
	registered *identity.Identity,
) problemList {
	var problems problemList

	problems.require(env.Producer == registered.ServiceName(), "producer: must equal the registered serviceName")
	problems.require(payload.AccountID == registered.AccountID(), "payload.accountId: must equal the registered accountId")
	problems.require(
		payload.StrategyID == registered.StrategyID(), "payload.strategyId: must equal the registered strategyId",
	)
	problems.require(payload.GroupID == registered.GroupID(), "payload.groupId: must equal the registered groupId")
	problems.require(payload.SecretKey != "", "payload.secretKey: missing")

	return problems
}

func requiredPayloadFieldProblems(payload *recommendationevents.RecommendationCreatedPayload) problemList {
	var problems problemList

	problems.require(payload.RecommendationID != "", "payload.recommendationId: missing")
	problems.require(payload.SourceEventID != "", "payload.sourceEventId: missing")
	problems.require(payload.RunID != "", "payload.runId: missing")
	problems.require(payload.Instrument != "", "payload.instrument: missing")
	problems.require(payload.Reason != "", "payload.reason: missing")
	problems.require(payload.ProcessingTimeMs >= 0, "payload.processingTimeMs: must not be negative")

	return problems
}

func signalProblems(payload *recommendationevents.RecommendationCreatedPayload) problemList {
	var problems problemList

	signalKnown := isKnownSignal(payload.Signal)

	problems.require(signalKnown, "payload.signal: must be BUY, SELL or HOLD")
	problems.require(isUnitInterval(payload.Confidence), "payload.confidence: must be a finite number in [0,1]")
	problems.require(isKnownDataQuality(payload.DataQuality), "payload.dataQuality: must be OK or DEGRADED")

	if signalKnown {
		if problem := quantityProblem(payload.Signal, payload.SuggestedQuantity); problem != "" {
			problems = append(problems, problem)
		}
	}

	return problems
}

func quantityProblem(signal string, quantity int) string {
	switch {
	case quantity < 0:
		return "payload.suggestedQuantity: must not be negative"
	case signal == string(strategy.SignalHold) && quantity != 0:
		return "payload.suggestedQuantity: must be 0 for HOLD"
	case signal != string(strategy.SignalHold) && quantity == 0:
		return "payload.suggestedQuantity: must be positive for BUY and SELL"
	default:
		return ""
	}
}

func metadataProblems(payload *recommendationevents.RecommendationCreatedPayload) problemList {
	if payload.Metadata == nil {
		return problemList{"payload.metadata: missing"}
	}

	if _, err := json.Marshal(payload.Metadata); err != nil {
		return problemList{"payload.metadata: not JSON-encodable"}
	}

	return nil
}

func isKnownSignal(signal string) bool {
	switch strategy.Signal(signal) {
	case strategy.SignalBuy, strategy.SignalSell, strategy.SignalHold:
		return true
	default:
		return false
	}
}

func isKnownDataQuality(quality string) bool {
	switch strategy.DataQuality(quality) {
	case strategy.DataQualityOK, strategy.DataQualityDegraded:
		return true
	default:
		return false
	}
}

func isUnitInterval(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value >= 0 && value <= 1
}
