package strategy_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

func TestHoldStrategyAlwaysDecidesHold(t *testing.T) {
	t.Parallel()

	decision := strategy.HoldStrategy{}.Advance(market.Candle{})

	if decision.Signal() != strategy.SignalHold {
		t.Fatalf("expected signal HOLD, got %q", decision.Signal())
	}

	if decision.Confidence() != 0 {
		t.Fatalf("expected confidence 0, got %v", decision.Confidence())
	}

	if decision.SuggestedQuantity() != 0 {
		t.Fatalf("expected suggestedQuantity 0, got %v", decision.SuggestedQuantity())
	}

	if decision.DataQuality() != strategy.DataQualityOK {
		t.Fatalf("expected dataQuality OK, got %q", decision.DataQuality())
	}

	if decision.Reason() == "" {
		t.Fatalf("expected a human-readable reason")
	}
}
