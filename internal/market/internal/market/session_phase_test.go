package market_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/market"
)

func TestSessionPhaseAllowsEntriesForMainSessionPhases(t *testing.T) {
	t.Parallel()

	cases := map[market.SessionPhase]bool{
		market.SessionPhaseMainSession:        true,
		market.SessionPhaseMainSessionWarmup:  true,
		market.SessionPhaseFlatten:            false,
		market.SessionPhaseOutsideMainSession: false,
		"":                                    false,
		"UNKNOWN":                             false,
	}
	for phase, want := range cases {
		if got := phase.AllowsEntries(); got != want {
			t.Fatalf("SessionPhase(%q).AllowsEntries() = %v, want %v", phase, got, want)
		}
	}
}
