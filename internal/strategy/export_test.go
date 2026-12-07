package strategy

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
)

type WireEnvelopeForTest = wireEnvelope

type WireCandlePayloadForTest = wireCandlePayload

type WireInstrumentForTest = wireInstrument

var (
	TestIdentityForTest    = testIdentity
	FixedClockForTest      = fixedClock
	CandleClosedForTest    = candleClosedOf
	DeterministicIDForTest = deterministicID
)

func NewRawDecisionForTest(signal Signal, confidence float64, suggestedQuantity int, dataQuality DataQuality, reason string) Decision {
	return Decision{
		signal:            signal,
		confidence:        confidence,
		suggestedQuantity: suggestedQuantity,
		dataQuality:       dataQuality,
		reason:            reason,
	}
}

func (h *Handler) BuildRecommendationForTest(cc market.CandleClosed, decision Decision, start time.Time) (Recommendation, error) {
	return h.buildRecommendation(cc, decision, start)
}

func (h *Handler) ClockNowForTest() time.Time {
	return h.clockNow()
}
