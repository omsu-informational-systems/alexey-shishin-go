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

	if component.Status != health.StatusDOWN {
		t.Fatalf("expected component status %s, got %s", health.StatusDOWN, component.Status)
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

func TestAggregateRegistrationComponentUnknownBeforeRegistered(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "registration", status: health.StatusUNKNOWN},
	)

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusUP {
		t.Fatalf("expected status %s while registration is still unknown, got %s", health.StatusUP, report.Status)
	}

	if report.Components["registration"].Status != health.StatusUNKNOWN {
		t.Fatalf("expected registration component UNKNOWN, got %v", report.Components["registration"])
	}
}

func TestAggregateRegistrationComponentUpAfterRegistered(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "registration", status: health.StatusUP},
	)

	report := r.Aggregate(context.Background())

	if report.Components["registration"].Status != health.StatusUP {
		t.Fatalf("expected registration component UP, got %v", report.Components["registration"])
	}
}

func TestAggregateRegistrationComponentDownWithReasonAfterRejected(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "registration", status: health.StatusDOWN, details: "duplicate accountId"},
	)

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusDEGRADED {
		t.Fatalf("expected overall status %s, got %s", health.StatusDEGRADED, report.Status)
	}

	component := report.Components["registration"]
	if component.Status != health.StatusDOWN {
		t.Fatalf("expected registration component DOWN, got %v", component)
	}

	if component.Details != "duplicate accountId" {
		t.Fatalf("expected rejection reason in details, got %q", component.Details)
	}
}

func TestAggregateBrokerCheckersAreIndependentAndDoNotMaskEachOther(t *testing.T) {
	t.Parallel()

	r := health.NewRegistry(
		stubChecker{name: "kafka-producer", status: health.StatusUP},
		stubChecker{name: "registration-reader", status: health.StatusUP},
		stubChecker{name: "candle-reader", status: health.StatusDOWN, details: "connection refused"},
	)

	report := r.Aggregate(context.Background())

	if report.Status != health.StatusDEGRADED {
		t.Fatalf("expected overall status %s, got %s", health.StatusDEGRADED, report.Status)
	}

	if report.Components["kafka-producer"].Status != health.StatusUP {
		t.Fatalf("expected kafka-producer to remain UP, got %v", report.Components["kafka-producer"])
	}

	if report.Components["registration-reader"].Status != health.StatusUP {
		t.Fatalf("expected registration-reader to remain UP, got %v", report.Components["registration-reader"])
	}

	if report.Components["candle-reader"].Status != health.StatusDOWN {
		t.Fatalf("expected candle-reader DOWN to be visible, not masked, got %v", report.Components["candle-reader"])
	}
}
