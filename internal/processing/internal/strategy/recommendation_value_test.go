package strategy_test

import (
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func validRecommendationSpec(t *testing.T) strategy.RecommendationSpec {
	t.Helper()

	decision, err := strategy.NewHold(strategy.DataQualityOK, "reason", "NO_SIGNAL", strategy.Diagnostics{})
	if err != nil {
		t.Fatalf("new hold: %v", err)
	}

	return strategy.RecommendationSpec{
		ID:             "rec-1",
		EventID:        "event-1",
		SourceEventID:  "candle-event-1",
		CorrelationID:  "corr-1",
		OccurredAt:     time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		ProcessingTime: 5 * time.Millisecond,
		RunID:          "run-1",
		Ticker:         "GOLD",
		SequenceNumber: 42,
		AccountID:      "acc-1",
		StrategyID:     "strat-1",
		GroupID:        "group-1",
		Producer:       "vwap-reversion",
		Decision:       decision,
	}
}

func TestNewRecommendationLinksCausationToTheSourceCandle(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	rec, err := strategy.NewRecommendation(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.CausationID() != spec.SourceEventID {
		t.Fatalf("expected causationId to equal sourceEventId, got %q", rec.CausationID())
	}
}

func TestNewRecommendationRejectsEachBrokenInvariant(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*strategy.RecommendationSpec){
		"missing ID":              func(s *strategy.RecommendationSpec) { s.ID = "" },
		"missing EventID":         func(s *strategy.RecommendationSpec) { s.EventID = "" },
		"missing SourceEventID":   func(s *strategy.RecommendationSpec) { s.SourceEventID = "" },
		"missing CorrelationID":   func(s *strategy.RecommendationSpec) { s.CorrelationID = "" },
		"missing RunID":           func(s *strategy.RecommendationSpec) { s.RunID = "" },
		"missing Ticker":          func(s *strategy.RecommendationSpec) { s.Ticker = "" },
		"missing AccountID":       func(s *strategy.RecommendationSpec) { s.AccountID = "" },
		"missing StrategyID":      func(s *strategy.RecommendationSpec) { s.StrategyID = "" },
		"missing GroupID":         func(s *strategy.RecommendationSpec) { s.GroupID = "" },
		"missing Producer":        func(s *strategy.RecommendationSpec) { s.Producer = "" },
		"zero OccurredAt":         func(s *strategy.RecommendationSpec) { s.OccurredAt = time.Time{} },
		"negative ProcessingTime": func(s *strategy.RecommendationSpec) { s.ProcessingTime = -time.Millisecond },
		"negative SequenceNumber": func(s *strategy.RecommendationSpec) { s.SequenceNumber = -1 },
		"zero Decision":           func(s *strategy.RecommendationSpec) { s.Decision = strategy.Decision{} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec := validRecommendationSpec(t)
			mutate(&spec)

			if _, err := strategy.NewRecommendation(spec); err == nil {
				t.Fatalf("expected an error for %s", name)
			}
		})
	}
}
