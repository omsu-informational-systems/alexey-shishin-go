package strategy_test

import (
	"math"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

type rawDecisionSpec struct {
	signal            strategy.Signal
	confidence        float64
	quantity          int
	dataQuality       strategy.DataQuality
	reason            string
	positionEffect    strategy.PositionEffect
	hasTargetPosition bool
	diagnostics       map[string]any
}

func validRawDecisionSpec() rawDecisionSpec {
	return rawDecisionSpec{
		signal:      strategy.SignalHold,
		dataQuality: strategy.DataQualityOK,
		reason:      "r",
		diagnostics: map[string]any{},
	}
}

func (s rawDecisionSpec) decision() strategy.Decision {
	return strategy.NewRawDecisionFullForTest(
		s.signal, s.confidence, s.quantity, s.dataQuality, s.reason, s.positionEffect, 0, s.hasTargetPosition,
		strategy.NewRawDiagnosticsForTest(s.diagnostics),
	)
}

func guardedDecision(spec rawDecisionSpec) strategy.Decision {
	guard := strategy.NewContractGuard(strategy.FixedDecisionStrategyForTest{Decision: spec.decision()}, nil)

	return guard.Advance(market.Candle{})
}

func TestContractGuardPassesThroughValidDecisions(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*rawDecisionSpec){
		"hold": func(*rawDecisionSpec) {},
		"buy": func(s *rawDecisionSpec) {
			s.signal, s.confidence, s.quantity = strategy.SignalBuy, 0.5, 1
		},
		"sell": func(s *rawDecisionSpec) {
			s.signal, s.confidence, s.quantity = strategy.SignalSell, 1, 2
		},
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec := validRawDecisionSpec()
			mutate(&spec)

			got := guardedDecision(spec)
			if got.Signal() != spec.signal || got.SuggestedQuantity() != spec.quantity || got.DataQuality() != strategy.DataQualityOK {
				t.Fatalf("expected the valid decision to pass through unchanged, got %+v", got)
			}
		})
	}
}

func TestContractGuardReplacesContractViolationsWithDegradedHold(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*rawDecisionSpec){
		"unknown signal":          func(s *rawDecisionSpec) { s.signal = "BOGUS" },
		"NaN confidence":          func(s *rawDecisionSpec) { s.confidence = math.NaN() },
		"infinite confidence":     func(s *rawDecisionSpec) { s.confidence = math.Inf(1) },
		"confidence out of range": func(s *rawDecisionSpec) { s.confidence = 1.5 },
		"negative quantity": func(s *rawDecisionSpec) {
			s.signal, s.quantity = strategy.SignalBuy, -1
		},
		"hold with quantity":     func(s *rawDecisionSpec) { s.quantity = 1 },
		"buy with zero quantity": func(s *rawDecisionSpec) { s.signal = strategy.SignalBuy },
		"unknown data quality":   func(s *rawDecisionSpec) { s.dataQuality = "WEIRD" },
		"empty reason":           func(s *rawDecisionSpec) { s.reason = "" },
		"non-finite metadata":    func(s *rawDecisionSpec) { s.diagnostics = map[string]any{"deviation": math.NaN()} },
		"close without target position": func(s *rawDecisionSpec) {
			s.signal, s.confidence, s.quantity, s.positionEffect = strategy.SignalSell, 1, 1, strategy.PositionEffectClose
		},
		"close with hold signal": func(s *rawDecisionSpec) {
			s.positionEffect, s.hasTargetPosition = strategy.PositionEffectClose, true
		},
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec := validRawDecisionSpec()
			mutate(&spec)

			assertDegradedHold(t, guardedDecision(spec))
		})
	}
}

func TestContractGuardRecoversFromPanic(t *testing.T) {
	t.Parallel()

	guard := strategy.NewContractGuard(strategy.PanickingStrategyForTest{}, nil)
	assertDegradedHold(t, guard.Advance(market.Candle{}))
}

func assertDegradedHold(t *testing.T, d strategy.Decision) {
	t.Helper()

	if d.Signal() != strategy.SignalHold || d.Confidence() != 0 || d.SuggestedQuantity() != 0 {
		t.Fatalf("expected a replaced HOLD/0/0, got %q/%v/%d", d.Signal(), d.Confidence(), d.SuggestedQuantity())
	}

	if d.DataQuality() != strategy.DataQualityDegraded {
		t.Fatalf("expected replaced dataQuality to be DEGRADED, got %q", d.DataQuality())
	}

	if d.Reason() == "" {
		t.Fatalf("expected a non-empty reason explaining the replacement")
	}
}
