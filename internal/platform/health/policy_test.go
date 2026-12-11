package health_test

import (
	"context"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func TestDefaultPolicyMatchesCurrentBehavior(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		statuses []health.Status
		want     health.Status
	}{
		{"empty", nil, health.StatusUP},
		{"all up", []health.Status{health.StatusUP, health.StatusUP}, health.StatusUP},
		{"unknown ignored", []health.Status{health.StatusUNKNOWN, health.StatusUNKNOWN}, health.StatusUP},
		{"degraded ignored", []health.Status{health.StatusDEGRADED, health.StatusUP}, health.StatusUP},
		{"one down degrades", []health.Status{health.StatusUP, health.StatusDOWN}, health.StatusDEGRADED},
		{
			"all down still degraded, never down",
			[]health.Status{health.StatusDOWN, health.StatusDOWN},
			health.StatusDEGRADED,
		},
		{
			"down mixed with unknown and degraded",
			[]health.Status{health.StatusUNKNOWN, health.StatusDEGRADED, health.StatusDOWN},
			health.StatusDEGRADED,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			got := health.DefaultPolicy(c.statuses)
			if got != c.want {
				t.Fatalf("DefaultPolicy(%v) = %s, want %s", c.statuses, got, c.want)
			}
		})
	}
}

func alwaysDownOnAnyUnknownPolicy(statuses []health.Status) health.Status {
	for _, status := range statuses {
		if status == health.StatusUNKNOWN {
			return health.StatusDOWN
		}
	}

	return health.DefaultPolicy(statuses)
}

func TestRegistryWithCustomPolicyOverridesAggregationWithoutChangingRegistry(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		recordChecker bool
		want          health.Status
	}{
		{"unknown becomes down under custom policy", false, health.StatusDOWN},
		{"up stays up under custom policy", true, health.StatusUP},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			checker := broker.NewLivenessChecker("cache")
			if c.recordChecker {
				checker.Record(nil)
			}

			r := health.NewRegistry(checker).With(health.WithPolicy(alwaysDownOnAnyUnknownPolicy))

			report := r.Aggregate(context.Background())

			if report.Status != c.want {
				t.Fatalf("expected status %s, got %s", c.want, report.Status)
			}
		})
	}
}
