package broker_test

import (
	"context"
	"errors"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/transport/broker"
)

func TestLivenessCheckerStartsUnknown(t *testing.T) {
	t.Parallel()

	c := broker.NewLivenessChecker("candle-reader")

	status := c.Check(context.Background()).Status
	if status != health.StatusUNKNOWN {
		t.Fatalf("expected UNKNOWN before any Record call, got %s", status)
	}
}

func TestLivenessCheckerUpAfterSuccess(t *testing.T) {
	t.Parallel()

	c := broker.NewLivenessChecker("candle-reader")
	c.Record(nil)

	checked := c.Check(context.Background())

	status, details := checked.Status, checked.Details
	if status != health.StatusUP {
		t.Fatalf("expected UP, got %s", status)
	}

	if details != "" {
		t.Fatalf("expected empty details on UP, got %q", details)
	}
}

func TestLivenessCheckerDownAfterFailureDoesNotMaskOthers(t *testing.T) {
	t.Parallel()

	heartbeat := broker.NewLivenessChecker("kafka-producer")
	registration := broker.NewLivenessChecker("registration-reader")
	candles := broker.NewLivenessChecker("candle-reader")

	heartbeat.Record(nil)
	registration.Record(nil)
	candles.Record(errors.New("dial tcp 10.0.0.1:9094: connection refused"))

	registry := health.NewRegistry(heartbeat, registration, candles)
	report := registry.Aggregate(context.Background())

	if report.Components["candle-reader"].Status != health.StatusDOWN {
		t.Fatalf("expected candle-reader DOWN, got %v", report.Components["candle-reader"])
	}

	if report.Components["candle-reader"].Details != broker.UnavailableDetails {
		t.Fatalf("expected generic details without the client error, got %q", report.Components["candle-reader"].Details)
	}

	if report.Components["kafka-producer"].Status != health.StatusUP {
		t.Fatalf("expected kafka-producer to remain UP despite candle-reader failure, got %v", report.Components["kafka-producer"])
	}

	if report.Status != health.StatusDEGRADED {
		t.Fatalf("expected overall DEGRADED, got %s", report.Status)
	}
}
