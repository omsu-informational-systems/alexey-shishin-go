package strategy

import (
	"math"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
)

type panickingStrategy struct{}

func (panickingStrategy) Advance(market.Candle) Decision {
	panic("boom")
}

func rawDecision(signal Signal, confidence float64, quantity int, dataQuality DataQuality, reason string, positionEffect PositionEffect, targetPosition int, hasTargetPosition bool, diagnostics map[string]any) Decision {
	values, err := NewDiagnostics(diagnostics)
	if err != nil {
		values = Diagnostics{}
	}

	return Decision{
		signal:            signal,
		confidence:        confidence,
		suggestedQuantity: quantity,
		dataQuality:       dataQuality,
		reason:            reason,
		positionEffect:    positionEffect,
		targetPosition:    targetPosition,
		hasTargetPosition: hasTargetPosition,
		rule:              "NO_SIGNAL",
		diagnostics:       values,
	}
}

func validHoldDecision() Decision {
	return rawDecision(SignalHold, 0, 0, DataQualityOK, "r", "", 0, false, map[string]any{})
}

func TestContractGuardPassesThroughValidHold(t *testing.T) {
	g := NewContractGuard(fixedDecisionStrategy{decision: validHoldDecision()}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != SignalHold || got.DataQuality() != DataQualityOK {
		t.Fatalf("expected valid HOLD to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidBuy(t *testing.T) {
	d := rawDecision(SignalBuy, 0.5, 1, DataQualityOK, "r", "", 0, false, map[string]any{})
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != SignalBuy || got.SuggestedQuantity() != 1 {
		t.Fatalf("expected valid BUY to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidSell(t *testing.T) {
	d := rawDecision(SignalSell, 1, 2, DataQualityOK, "r", "", 0, false, map[string]any{})
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != SignalSell || got.SuggestedQuantity() != 2 {
		t.Fatalf("expected valid SELL to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardReplacesUnknownSignal(t *testing.T) {
	d := validHoldDecision()
	d.signal = "BOGUS"
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	got := g.Advance(market.Candle{})
	assertDegradedHold(t, got)
}

func TestContractGuardReplacesNaNConfidence(t *testing.T) {
	d := validHoldDecision()
	d.confidence = math.NaN()
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesInfConfidence(t *testing.T) {
	d := validHoldDecision()
	d.confidence = math.Inf(1)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesConfidenceOutOfRange(t *testing.T) {
	d := validHoldDecision()
	d.confidence = 1.5
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesNegativeQuantity(t *testing.T) {
	d := rawDecision(SignalBuy, 0, -1, DataQualityOK, "r", "", 0, false, nil)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesHoldWithNonZeroQuantity(t *testing.T) {
	d := validHoldDecision()
	d.suggestedQuantity = 1
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesBuyWithZeroQuantity(t *testing.T) {
	d := rawDecision(SignalBuy, 0, 0, DataQualityOK, "r", "", 0, false, nil)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesUnknownDataQuality(t *testing.T) {
	d := validHoldDecision()
	d.dataQuality = "WEIRD"
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesEmptyReason(t *testing.T) {
	d := validHoldDecision()
	d.reason = ""
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesNonFiniteMetadataNumber(t *testing.T) {
	d := validHoldDecision()
	d.diagnostics = Diagnostics{values: map[string]any{"deviation": math.NaN()}}
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesCloseWithoutTargetPositionZero(t *testing.T) {
	d := rawDecision(SignalSell, 1, 1, DataQualityOK, "r", PositionEffectClose, 0, false, nil)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesCloseWithHoldSignal(t *testing.T) {
	d := rawDecision(SignalHold, 0, 0, DataQualityOK, "r", PositionEffectClose, 0, true, nil)
	g := NewContractGuard(fixedDecisionStrategy{decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardRecoversFromPanic(t *testing.T) {
	g := NewContractGuard(panickingStrategy{}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func assertDegradedHold(t *testing.T, d Decision) {
	t.Helper()

	if d.Signal() != SignalHold {
		t.Fatalf("expected replaced signal to be HOLD, got %q", d.Signal())
	}

	if d.Confidence() != 0 {
		t.Fatalf("expected replaced confidence to be 0, got %v", d.Confidence())
	}

	if d.SuggestedQuantity() != 0 {
		t.Fatalf("expected replaced suggestedQuantity to be 0, got %d", d.SuggestedQuantity())
	}

	if d.DataQuality() != DataQualityDegraded {
		t.Fatalf("expected replaced dataQuality to be DEGRADED, got %q", d.DataQuality())
	}

	if d.Reason() == "" {
		t.Fatalf("expected a non-empty reason explaining the replacement")
	}
}
