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

const minWindow = 2

func (p Params) Validate() error {
	if violation := p.validateWindow(); violation != nil {
		return violation
	}

	if violation := p.validateEntryDeviation(); violation != nil {
		return violation
	}

	if violation := p.validateExitDeviation(); violation != nil {
		return violation
	}

	if p.EntryLots < 1 {
		return fmt.Errorf("vwap: EntryLots must be at least 1, got %d", p.EntryLots)
	}

	return nil
}

func (p Params) validateWindow() error {
	if p.Window < minWindow {
		return fmt.Errorf("vwap: Window must be at least %d, got %d", minWindow, p.Window)
	}

	if p.MinCandles < minWindow || p.MinCandles > p.Window {
		return fmt.Errorf("vwap: MinCandles must be between %d and Window (%d), got %d", minWindow, p.Window, p.MinCandles)
	}

	return nil
}

func (p Params) validateEntryDeviation() error {
	if math.IsNaN(p.EntryDeviation) || math.IsInf(p.EntryDeviation, 0) {
		return fmt.Errorf("vwap: EntryDeviation must be finite, got %v", p.EntryDeviation)
	}

	if p.EntryDeviation <= 0 {
		return fmt.Errorf("vwap: EntryDeviation must be positive, got %v", p.EntryDeviation)
	}

	return nil
}

func (p Params) validateExitDeviation() error {
	if math.IsNaN(p.ExitDeviation) || math.IsInf(p.ExitDeviation, 0) {
		return fmt.Errorf("vwap: ExitDeviation must be finite, got %v", p.ExitDeviation)
	}

	if p.ExitDeviation < 0 || p.ExitDeviation >= p.EntryDeviation {
		return fmt.Errorf(
			"vwap: ExitDeviation must be in [0, EntryDeviation) (EntryDeviation=%v), got %v",
			p.EntryDeviation, p.ExitDeviation,
		)
	}

	return nil
}
