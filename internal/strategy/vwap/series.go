package vwap

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

type seriesKey struct {
	runID  string
	ticker string
}

type dayState struct {
	initialized    bool
	tradingDate    string
	win            *window
	lastCandleTime time.Time
	hasLastCandle  bool
}

type memo struct {
	has        bool
	candleTime time.Time
	decision   strategy.Decision
}

type series struct {
	day          dayState
	position     int
	positionDate string
	memo         memo
}

func newSeries(capacity int) *series {
	return &series{
		day: dayState{win: newWindow(capacity)},
	}
}
