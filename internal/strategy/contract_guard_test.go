package strategy

import (
	"math"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type panickingStrategy struct{}

func (panickingStrategy) Decide(events.CandleClosedPayload) Decision {
	panic("boom")
}

func validHoldDecision() Decision {
	return Decision{
		Signal:      events.SignalHold,
		Confidence:  0,
		DataQuality: events.DataQualityOK,
		Reason:      "r",
		Metadata:    map[string]any{"rule": "NO_SIGNAL"},
	}
}

func TestContractGuardPassesThroughValidHold(t *testing.T) {
	g := NewContractGuard(fixedDecisionStrategy{decision: validHoldDecision()}, nil)
	got := g.Decide(events.CandleClosedPayload{})
	if got.Signal != events.SignalHold || got.DataQuality != events.DataQualityOK {
		t.Fatalf("expected valid HOLD to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidBuy(t *testing.T) {
	d := Decision{Signal: events.SignalBuy, Confidence: 0.5, SuggestedQuantity: 1, DataQuality: events.DataQualityOK, Reason: "r", Metadata: map[string]any{}}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	got := g.Decide(events.CandleClosedPayload{})
	if got.Signal != events.SignalBuy || got.SuggestedQuantity != 1 {
		t.Fatalf("expected valid BUY to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidSell(t *testing.T) {
	d := Decision{Signal: events.SignalSell, Confidence: 1, SuggestedQuantity: 2, DataQuality: events.DataQualityOK, Reason: "r", Metadata: map[string]any{}}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	got := g.Decide(events.CandleClosedPayload{})
	if got.Signal != events.SignalSell || got.SuggestedQuantity != 2 {
		t.Fatalf("expected valid SELL to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardReplacesUnknownSignal(t *testing.T) {
	d := validHoldDecision()
	d.Signal = "BOGUS"
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	got := g.Decide(events.CandleClosedPayload{})
	assertDegradedHold(t, got)
}

func TestContractGuardReplacesNaNConfidence(t *testing.T) {
	d := validHoldDecision()
	d.Confidence = math.NaN()
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesInfConfidence(t *testing.T) {
	d := validHoldDecision()
	d.Confidence = math.Inf(1)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesConfidenceOutOfRange(t *testing.T) {
	d := validHoldDecision()
	d.Confidence = 1.5
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesNegativeQuantity(t *testing.T) {
	d := Decision{Signal: events.SignalBuy, SuggestedQuantity: -1, DataQuality: events.DataQualityOK, Reason: "r"}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesHoldWithNonZeroQuantity(t *testing.T) {
	d := validHoldDecision()
	d.SuggestedQuantity = 1
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesBuyWithZeroQuantity(t *testing.T) {
	d := Decision{Signal: events.SignalBuy, SuggestedQuantity: 0, DataQuality: events.DataQualityOK, Reason: "r"}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesUnknownDataQuality(t *testing.T) {
	d := validHoldDecision()
	d.DataQuality = "WEIRD"
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesEmptyReason(t *testing.T) {
	d := validHoldDecision()
	d.Reason = ""
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesNonFiniteMetadataNumber(t *testing.T) {
	d := validHoldDecision()
	d.Metadata = map[string]any{"deviation": math.NaN()}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesCloseWithoutTargetPositionZero(t *testing.T) {
	d := Decision{
		Signal:            events.SignalSell,
		Confidence:        1,
		SuggestedQuantity: 1,
		DataQuality:       events.DataQualityOK,
		Reason:            "r",
		Metadata:          map[string]any{events.MetadataKeyPositionEffect: events.PositionEffectClose},
	}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardReplacesCloseWithHoldSignal(t *testing.T) {
	d := validHoldDecision()
	d.Metadata = map[string]any{
		events.MetadataKeyPositionEffect: events.PositionEffectClose,
		events.MetadataKeyTargetPosition: 0,
	}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func TestContractGuardRecoversFromPanic(t *testing.T) {
	g := NewContractGuard(panickingStrategy{}, nil)
	assertDegradedHold(t, g.Decide(events.CandleClosedPayload{}))
}

func assertDegradedHold(t *testing.T, d Decision) {
	t.Helper()
	if d.Signal != events.SignalHold {
		t.Fatalf("expected replaced signal to be HOLD, got %q", d.Signal)
	}
	if d.Confidence != 0 {
		t.Fatalf("expected replaced confidence to be 0, got %v", d.Confidence)
	}
	if d.SuggestedQuantity != 0 {
		t.Fatalf("expected replaced suggestedQuantity to be 0, got %d", d.SuggestedQuantity)
	}
	if d.DataQuality != events.DataQualityDegraded {
		t.Fatalf("expected replaced dataQuality to be DEGRADED, got %q", d.DataQuality)
	}
	if d.Reason == "" {
		t.Fatalf("expected a non-empty reason explaining the replacement")
	}
}
