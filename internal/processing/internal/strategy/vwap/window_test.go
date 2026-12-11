package vwap_test

import (
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy/vwap"
)

func TestWindowFillsUpToCapacity(t *testing.T) {
	t.Parallel()

	w := vwap.NewWindowForTest(3)
	w.Add(10, 10, 1)
	w.Add(20, 20, 1)

	if w.Len() != 2 {
		t.Fatalf("expected len 2, got %d", w.Len())
	}
}

func TestWindowEvictsOldestBeyondCapacity(t *testing.T) {
	t.Parallel()

	w := vwap.NewWindowForTest(2)
	w.Add(10, 10, 1)
	w.Add(20, 20, 1)
	w.Add(30, 30, 1)

	if w.Len() != 2 {
		t.Fatalf("expected len capped at 2, got %d", w.Len())
	}

	v, ok := w.VWAP()
	if !ok {
		t.Fatalf("expected vwap to be defined")
	}

	want := (20.0 + 30.0) / 2.0
	if v != want {
		t.Fatalf("expected vwap over last 2 bars %v, got %v", want, v)
	}
}

func TestWindowVWAPOverLast3Bars(t *testing.T) {
	t.Parallel()

	w := vwap.NewWindowForTest(3)
	w.Add(10, 10, 2)
	w.Add(20, 20, 3)
	w.Add(30, 30, 5)

	v, ok := w.VWAP()
	if !ok {
		t.Fatalf("expected vwap to be defined")
	}

	want := (10.0*2 + 20.0*3 + 30.0*5) / (2.0 + 3.0 + 5.0)
	if v != want {
		t.Fatalf("expected vwap %v, got %v", want, v)
	}
}

func TestWindowVWAPUndefinedWhenVolumeSumIsZero(t *testing.T) {
	t.Parallel()

	w := vwap.NewWindowForTest(3)
	w.Add(10, 10, 0)
	w.Add(20, 20, 0)

	_, ok := w.VWAP()
	if ok {
		t.Fatalf("expected vwap to be undefined when total volume is zero")
	}
}
