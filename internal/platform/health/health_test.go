package health_test

import (
	"context"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

type stubChecker struct {
	name    string
	status  health.Status
	details string
}

func (s stubChecker) Name() string { return s.name }

func (s stubChecker) Check(_ context.Context) health.Component {
	return health.Component{Status: s.status, Details: s.details}
}

func TestAggregateEmptyRegistryIsUP(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry()

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusUP {
		t.Fatalf("expected status %s, got %s", health.StatusUP, report.Status)
	}

	if len(report.Components) != 0 {
		t.Fatalf("expected empty components, got %v", report.Components)
	}
}

func TestAggregateOneDownIsDegraded(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "database", status: health.StatusDOWN, details: "connection unavailable"},
	)

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusDEGRADED {
		t.Fatalf("expected status %s, got %s", health.StatusDEGRADED, report.Status)
	}

	component, ok := report.Components["database"]
	if !ok {
		t.Fatalf("expected component %q in report", "database")
	}

	if component.Status != health.StatusDOWN || component.Details != "connection unavailable" {
		t.Fatalf("expected component DOWN with its details, got %+v", component)
	}
}

func TestAggregateUnknownDoesNotDegrade(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "cache", status: health.StatusUNKNOWN},
	)

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusUP {
		t.Fatalf("expected status %s, got %s", health.StatusUP, report.Status)
	}
}
