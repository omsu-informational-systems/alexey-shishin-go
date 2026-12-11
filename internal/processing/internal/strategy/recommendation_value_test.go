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

func TestNewRecommendationValid(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	rec, err := strategy.NewRecommendation(spec)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if rec.ID() != spec.ID || rec.EventID() != spec.EventID || rec.SourceEventID() != spec.SourceEventID {
		t.Fatalf("ids not preserved: %+v", rec)
	}

	if rec.CausationID() != spec.SourceEventID {
		t.Fatalf("expected causationId to equal sourceEventId, got %q", rec.CausationID())
	}

	if !rec.OccurredAt().Equal(spec.OccurredAt) {
		t.Fatalf("occurredAt not preserved")
	}

	if rec.ProcessingTime() != spec.ProcessingTime {
		t.Fatalf("processingTime not preserved")
	}

	if rec.RunID() != spec.RunID || rec.Ticker() != spec.Ticker || rec.SequenceNumber() != spec.SequenceNumber {
		t.Fatalf("candle fields not preserved")
	}

	if rec.AccountID() != spec.AccountID || rec.StrategyID() != spec.StrategyID || rec.GroupID() != spec.GroupID || rec.Producer() != spec.Producer {
		t.Fatalf("identity fields not preserved")
	}
}

func TestNewRecommendationMissingIDs(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*strategy.RecommendationSpec){
		"ID":            func(s *strategy.RecommendationSpec) { s.ID = "" },
		"EventID":       func(s *strategy.RecommendationSpec) { s.EventID = "" },
		"SourceEventID": func(s *strategy.RecommendationSpec) { s.SourceEventID = "" },
		"CorrelationID": func(s *strategy.RecommendationSpec) { s.CorrelationID = "" },
		"RunID":         func(s *strategy.RecommendationSpec) { s.RunID = "" },
		"Ticker":        func(s *strategy.RecommendationSpec) { s.Ticker = "" },
		"AccountID":     func(s *strategy.RecommendationSpec) { s.AccountID = "" },
		"StrategyID":    func(s *strategy.RecommendationSpec) { s.StrategyID = "" },
		"GroupID":       func(s *strategy.RecommendationSpec) { s.GroupID = "" },
		"Producer":      func(s *strategy.RecommendationSpec) { s.Producer = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec := validRecommendationSpec(t)
			mutate(&spec)

			if _, err := strategy.NewRecommendation(spec); err == nil {
				t.Fatalf("expected error for missing %s", name)
			}
		})
	}
}

func TestNewRecommendationZeroOccurredAt(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	spec.OccurredAt = time.Time{}
	if _, err := strategy.NewRecommendation(spec); err == nil {
		t.Fatal("expected error for zero occurredAt")
	}
}

func TestNewRecommendationNegativeProcessingTime(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	spec.ProcessingTime = -time.Millisecond
	if _, err := strategy.NewRecommendation(spec); err == nil {
		t.Fatal("expected error for negative processingTime")
	}
}

func TestNewRecommendationNegativeSequenceNumber(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	spec.SequenceNumber = -1
	if _, err := strategy.NewRecommendation(spec); err == nil {
		t.Fatal("expected error for negative sequenceNumber")
	}
}

func TestNewRecommendationRejectsZeroDecision(t *testing.T) {
	t.Parallel()

	spec := validRecommendationSpec(t)

	spec.Decision = strategy.Decision{}
	if _, err := strategy.NewRecommendation(spec); err == nil {
		t.Fatal("expected error for zero decision")
	}
}
