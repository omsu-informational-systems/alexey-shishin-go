package recommendationresult_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationresult"
)

func validSpec() recommendationresult.ResultSpec {
	execution := recommendationresult.NewExecution("EXECUTED", "BUY", 10)

	return recommendationresult.ResultSpec{
		EventID:          "result-event-1",
		CausationID:      "recommendation-event-1",
		RecommendationID: "recommendation-1",
		SourceEventID:    "candle-1",
		RunID:            "run-1",
		AccountID:        "acc-1",
		StrategyID:       "strat-1",
		Ticker:           "SBER",
		SequenceNumber:   51,
		Status:           recommendationresult.StatusAccepted,
		StatusReason:     "included in the consensus window",
		AccountSignal:    "BUY",
		Execution:        &execution,
	}
}

func mustResult(t *testing.T, spec recommendationresult.ResultSpec) recommendationresult.Result {
	t.Helper()

	result, err := recommendationresult.NewResult(spec)
	if err != nil {
		t.Fatalf("new result: %v", err)
	}

	return result
}

func TestNewResultKeepsEveryField(t *testing.T) {
	t.Parallel()

	spec := validSpec()
	result := mustResult(t, spec)

	if result.EventID() != spec.EventID || result.CausationID() != spec.CausationID ||
		result.RecommendationID() != spec.RecommendationID || result.SourceEventID() != spec.SourceEventID ||
		result.RunID() != spec.RunID || result.Ticker() != spec.Ticker || result.SequenceNumber() != spec.SequenceNumber ||
		result.Status() != spec.Status || result.StatusReason() != spec.StatusReason ||
		result.AccountSignal() != spec.AccountSignal {
		t.Fatalf("fields not preserved: %+v", result)
	}

	execution, ok := result.Execution()
	if !ok || execution.Status() != "EXECUTED" || execution.Side() != "BUY" || execution.Quantity() != 10 {
		t.Fatalf("execution not preserved: %+v ok=%v", execution, ok)
	}
}

func TestNewResultWithoutExecutionReportsNoExecution(t *testing.T) {
	t.Parallel()

	spec := validSpec()
	spec.Execution = nil

	if _, ok := mustResult(t, spec).Execution(); ok {
		t.Fatal("expected no execution")
	}
}

func TestNewResultRejectsMissingRequiredFields(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*recommendationresult.ResultSpec){
		"EventID":          func(s *recommendationresult.ResultSpec) { s.EventID = "" },
		"RecommendationID": func(s *recommendationresult.ResultSpec) { s.RecommendationID = "" },
		"AccountID":        func(s *recommendationresult.ResultSpec) { s.AccountID = "" },
		"StrategyID":       func(s *recommendationresult.ResultSpec) { s.StrategyID = "" },
		"Status":           func(s *recommendationresult.ResultSpec) { s.Status = "" },
	}

	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			spec := validSpec()
			mutate(&spec)

			if _, err := recommendationresult.NewResult(spec); err == nil {
				t.Fatalf("expected an error for a missing %s", name)
			}
		})
	}
}

func TestNewResultRejectsNegativeSequenceNumber(t *testing.T) {
	t.Parallel()

	spec := validSpec()
	spec.SequenceNumber = -1

	if _, err := recommendationresult.NewResult(spec); err == nil {
		t.Fatal("expected an error for a negative sequenceNumber")
	}
}

func TestResultAcceptedOnlyForAcceptedStatus(t *testing.T) {
	t.Parallel()

	cases := map[recommendationresult.Status]bool{
		recommendationresult.StatusAccepted: true,
		"REJECTED":                          false,
		"LATE":                              false,
		"SOMETHING_NEW":                     false,
	}

	for status, want := range cases {
		spec := validSpec()
		spec.Status = status

		if got := mustResult(t, spec).Accepted(); got != want {
			t.Fatalf("status %q: expected Accepted()=%v, got %v", status, want, got)
		}
	}
}

func TestResultIsForRequiresBothAccountAndStrategy(t *testing.T) {
	t.Parallel()

	registered := accounttest.Identity()

	cases := []struct {
		name      string
		accountID string
		strategy  string
		want      bool
	}{
		{"own account and strategy", registered.AccountID(), registered.StrategyID(), true},
		{"foreign account", "other-account", registered.StrategyID(), false},
		{"foreign strategy", registered.AccountID(), "other-strategy", false},
		{"foreign both", "other-account", "other-strategy", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			spec := validSpec()
			spec.AccountID = tc.accountID
			spec.StrategyID = tc.strategy

			if got := mustResult(t, spec).IsFor(registered); got != tc.want {
				t.Fatalf("expected IsFor=%v, got %v", tc.want, got)
			}
		})
	}
}

func TestResultIsForIgnoresGroupAndService(t *testing.T) {
	t.Parallel()

	registered := accounttest.IdentityWith(identity.IdentitySpec{GroupID: "group-x", ServiceName: "service-x"})

	if !mustResult(t, validSpec()).IsFor(registered) {
		t.Fatal("group and service name must not take part in matching")
	}
}
