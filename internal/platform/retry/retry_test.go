package retry_test

import (
	"context"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/retry"
)

func TestBackoffGrowsExponentiallyAndCaps(t *testing.T) {
	t.Parallel()

	backoffMin := 100 * time.Millisecond
	backoffMax := 1 * time.Second

	if got := retry.Backoff(1, backoffMin, backoffMax); got != backoffMin {
		t.Fatalf("attempt 1: expected %v, got %v", backoffMin, got)
	}

	if got := retry.Backoff(2, backoffMin, backoffMax); got != 2*backoffMin {
		t.Fatalf("attempt 2: expected %v, got %v", 2*backoffMin, got)
	}

	if got := retry.Backoff(3, backoffMin, backoffMax); got != 4*backoffMin {
		t.Fatalf("attempt 3: expected %v, got %v", 4*backoffMin, got)
	}

	if got := retry.Backoff(10, backoffMin, backoffMax); got != backoffMax {
		t.Fatalf("attempt 10: expected capped at %v, got %v", backoffMax, got)
	}
}

func TestBackoffFallsBackToDefaults(t *testing.T) {
	t.Parallel()

	if got := retry.Backoff(1, 0, 0); got != retry.DefaultBackoffFloor {
		t.Fatalf("expected %v, got %v", retry.DefaultBackoffFloor, got)
	}

	if got := retry.Backoff(100, 0, 0); got != retry.DefaultBackoffCeiling {
		t.Fatalf("expected %v, got %v", retry.DefaultBackoffCeiling, got)
	}
}

func TestSleepOrDoneReturnsContextErrorWhenCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := retry.SleepOrDone(ctx, time.Second); err == nil {
		t.Fatalf("expected context error, got nil")
	}
}

func TestSleepOrDoneReturnsNilAfterDelay(t *testing.T) {
	t.Parallel()

	if err := retry.SleepOrDone(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}
