package retry

import (
	"context"
	"testing"
	"time"
)

func TestBackoffGrowsExponentiallyAndCaps(t *testing.T) {
	min := 100 * time.Millisecond
	max := 1 * time.Second

	if got := Backoff(1, min, max); got != min {
		t.Fatalf("attempt 1: expected %v, got %v", min, got)
	}

	if got := Backoff(2, min, max); got != 2*min {
		t.Fatalf("attempt 2: expected %v, got %v", 2*min, got)
	}

	if got := Backoff(3, min, max); got != 4*min {
		t.Fatalf("attempt 3: expected %v, got %v", 4*min, got)
	}

	if got := Backoff(10, min, max); got != max {
		t.Fatalf("attempt 10: expected capped at %v, got %v", max, got)
	}
}

func TestBackoffFallsBackToDefaults(t *testing.T) {
	if got := Backoff(1, 0, 0); got != defaultBackoffMin {
		t.Fatalf("expected %v, got %v", defaultBackoffMin, got)
	}

	if got := Backoff(100, 0, 0); got != defaultBackoffMax {
		t.Fatalf("expected %v, got %v", defaultBackoffMax, got)
	}
}

func TestSleepOrDoneReturnsContextErrorWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := SleepOrDone(ctx, time.Second); err == nil {
		t.Fatalf("expected context error, got nil")
	}
}

func TestSleepOrDoneReturnsNilAfterDelay(t *testing.T) {
	if err := SleepOrDone(context.Background(), time.Millisecond); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}
