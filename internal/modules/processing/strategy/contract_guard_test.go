package strategy_test

import (
	"math"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

func rawDecision(
	signal strategy.Signal,
	confidence float64,
	quantity int,
	dataQuality strategy.DataQuality,
	reason string,
	positionEffect strategy.PositionEffect,
	targetPosition int,
	hasTargetPosition bool,
	diagnostics map[string]any,
) strategy.Decision {
	return strategy.NewRawDecisionFullForTest(
		signal, confidence, quantity, dataQuality, reason, positionEffect, targetPosition, hasTargetPosition,
		strategy.NewRawDiagnosticsForTest(diagnostics),
	)
}

func validHoldDecision() strategy.Decision {
	return rawDecision(strategy.SignalHold, 0, 0, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
}

func TestContractGuardPassesThroughValidHold(t *testing.T) {
	t.Parallel()

	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: validHoldDecision()}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != strategy.SignalHold || got.DataQuality() != strategy.DataQualityOK {
		t.Fatalf("expected valid HOLD to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidBuy(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalBuy, 0.5, 1, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != strategy.SignalBuy || got.SuggestedQuantity() != 1 {
		t.Fatalf("expected valid BUY to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardPassesThroughValidSell(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalSell, 1, 2, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)

	got := g.Advance(market.Candle{})
	if got.Signal() != strategy.SignalSell || got.SuggestedQuantity() != 2 {
		t.Fatalf("expected valid SELL to pass through unchanged, got %+v", got)
	}
}

func TestContractGuardReplacesUnknownSignal(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.Signal("BOGUS"), 0, 0, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	got := g.Advance(market.Candle{})
	assertDegradedHold(t, got)
}

func TestContractGuardReplacesNaNConfidence(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, math.NaN(), 0, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesInfConfidence(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, math.Inf(1), 0, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesConfidenceOutOfRange(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, 1.5, 0, strategy.DataQualityOK, "r", "", 0, false, map[string]any{})
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesNegativeQuantity(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalBuy, 0, -1, strategy.DataQualityOK, "r", "", 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesHoldWithNonZeroQuantity(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, 0, 1, strategy.DataQualityOK, "r", "", 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesBuyWithZeroQuantity(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalBuy, 0, 0, strategy.DataQualityOK, "r", "", 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesUnknownDataQuality(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, 0, 0, strategy.DataQuality("WEIRD"), "r", "", 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesEmptyReason(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, 0, 0, strategy.DataQualityOK, "", "", 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesNonFiniteMetadataNumber(t *testing.T) {
	t.Parallel()

	d := rawDecision(
		strategy.SignalHold, 0, 0, strategy.DataQualityOK, "r", "", 0, false,
		map[string]any{"deviation": math.NaN()},
	)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesCloseWithoutTargetPositionZero(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalSell, 1, 1, strategy.DataQualityOK, "r", strategy.PositionEffectClose, 0, false, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardReplacesCloseWithHoldSignal(t *testing.T) {
	t.Parallel()

	d := rawDecision(strategy.SignalHold, 0, 0, strategy.DataQualityOK, "r", strategy.PositionEffectClose, 0, true, nil)
	g := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: d}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func TestContractGuardRecoversFromPanic(t *testing.T) {
	t.Parallel()

	g := strategy.NewContractGuard(strategy.PanickingStrategyForTest{}, nil)
	assertDegradedHold(t, g.Advance(market.Candle{}))
}

func assertDegradedHold(t *testing.T, d strategy.Decision) {
	t.Helper()

	if d.Signal() != strategy.SignalHold {
		t.Fatalf("expected replaced signal to be HOLD, got %q", d.Signal())
	}

	if d.Confidence() != 0 {
		t.Fatalf("expected replaced confidence to be 0, got %v", d.Confidence())
	}

	if d.SuggestedQuantity() != 0 {
		t.Fatalf("expected replaced suggestedQuantity to be 0, got %d", d.SuggestedQuantity())
	}

	if d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected replaced dataQuality to be DEGRADED, got %q", d.DataQuality())
	}

	if d.Reason() == "" {
		t.Fatalf("expected a non-empty reason explaining the replacement")
	}
}
