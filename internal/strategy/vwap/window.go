package vwap

import "time"

type window struct {
	capacity int
	entries  []bar
}

func newWindow(capacity int) *window {
	return &window{
		capacity: capacity,
		entries:  make([]bar, 0, capacity),
	}
}

func (w *window) add(b bar) {
	if len(w.entries) == w.capacity {
		w.entries = w.entries[1:]
	}

	w.entries = append(w.entries, b)
}

func (w *window) len() int {
	return len(w.entries)
}

func (w *window) from() (time.Time, bool) {
	if len(w.entries) == 0 {
		return time.Time{}, false
	}

	return w.entries[0].candleTime, true
}

func (w *window) vwap() (float64, bool) {
	var sumTV, sumV float64
	for _, e := range w.entries {
		sumTV += float64(e.typicalPrice) * float64(e.volume)
		sumV += float64(e.volume)
	}

	if sumV == 0 {
		return 0, false
	}

	return float64(sumTV) / float64(sumV), true
}
