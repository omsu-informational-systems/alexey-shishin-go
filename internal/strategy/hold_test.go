package strategy

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

func TestHoldStrategyAlwaysDecidesHold(t *testing.T) {
	decision := HoldStrategy{}.Decide(events.CandleClosedPayload{RunID: "run-1"})

	if decision.Signal != events.SignalHold {
		t.Fatalf("expected signal HOLD, got %q", decision.Signal)
	}
	if decision.Confidence != 0 {
		t.Fatalf("expected confidence 0, got %v", decision.Confidence)
	}
	if decision.SuggestedQuantity != 0 {
		t.Fatalf("expected suggestedQuantity 0, got %v", decision.SuggestedQuantity)
	}
	if decision.DataQuality != events.DataQualityOK {
		t.Fatalf("expected dataQuality OK, got %q", decision.DataQuality)
	}
	if decision.Reason == "" {
		t.Fatalf("expected a human-readable reason")
	}
}
