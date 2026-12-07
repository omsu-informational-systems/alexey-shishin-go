package vwap

import "testing"

func barWithTP(tp, volume float64) bar {
	return bar{typicalPrice: tp, close: tp, volume: volume}
}

func TestWindowFillsUpToCapacity(t *testing.T) {
	w := newWindow(3)
	w.add(barWithTP(10, 1))
	w.add(barWithTP(20, 1))

	if w.len() != 2 {
		t.Fatalf("expected len 2, got %d", w.len())
	}
}

func TestWindowEvictsOldestBeyondCapacity(t *testing.T) {
	w := newWindow(2)
	w.add(barWithTP(10, 1))
	w.add(barWithTP(20, 1))
	w.add(barWithTP(30, 1))

	if w.len() != 2 {
		t.Fatalf("expected len capped at 2, got %d", w.len())
	}

	v, ok := w.vwap()
	if !ok {
		t.Fatalf("expected vwap to be defined")
	}

	want := (20.0 + 30.0) / 2.0
	if v != want {
		t.Fatalf("expected vwap over last 2 bars %v, got %v", want, v)
	}
}

func TestWindowVWAPOverLast3Bars(t *testing.T) {
	w := newWindow(3)
	w.add(barWithTP(10, 2))
	w.add(barWithTP(20, 3))
	w.add(barWithTP(30, 5))

	v, ok := w.vwap()
	if !ok {
		t.Fatalf("expected vwap to be defined")
	}

	want := (10.0*2 + 20.0*3 + 30.0*5) / (2.0 + 3.0 + 5.0)
	if v != want {
		t.Fatalf("expected vwap %v, got %v", want, v)
	}
}

func TestWindowVWAPUndefinedWhenVolumeSumIsZero(t *testing.T) {
	w := newWindow(3)
	w.add(barWithTP(10, 0))
	w.add(barWithTP(20, 0))

	_, ok := w.vwap()
	if ok {
		t.Fatalf("expected vwap to be undefined when total volume is zero")
	}
}
