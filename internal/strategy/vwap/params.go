package vwap

import (
	"fmt"
	"math"
)

type Params struct {
	Window         int
	MinCandles     int
	EntryDeviation float64
	ExitDeviation  float64
	EntryLots      int
	AllowShort     bool
}

func (p Params) Validate() error {
	if p.Window < 2 {
		return fmt.Errorf("vwap: Window must be at least 2, got %d", p.Window)
	}

	if p.MinCandles < 2 || p.MinCandles > p.Window {
		return fmt.Errorf("vwap: MinCandles must be between 2 and Window (%d), got %d", p.Window, p.MinCandles)
	}

	if math.IsNaN(p.EntryDeviation) || math.IsInf(p.EntryDeviation, 0) {
		return fmt.Errorf("vwap: EntryDeviation must be finite, got %v", p.EntryDeviation)
	}

	if p.EntryDeviation <= 0 {
		return fmt.Errorf("vwap: EntryDeviation must be positive, got %v", p.EntryDeviation)
	}

	if math.IsNaN(p.ExitDeviation) || math.IsInf(p.ExitDeviation, 0) {
		return fmt.Errorf("vwap: ExitDeviation must be finite, got %v", p.ExitDeviation)
	}

	if p.ExitDeviation < 0 || p.ExitDeviation >= p.EntryDeviation {
		return fmt.Errorf("vwap: ExitDeviation must be in [0, EntryDeviation) (EntryDeviation=%v), got %v", p.EntryDeviation, p.ExitDeviation)
	}

	if p.EntryLots < 1 {
		return fmt.Errorf("vwap: EntryLots must be at least 1, got %d", p.EntryLots)
	}

	return nil
}
