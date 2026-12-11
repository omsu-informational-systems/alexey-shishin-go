package strategy

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

type Strategy interface {
	Advance(candle market.Candle) Decision
}

type Clock interface {
	Now() time.Time
}

type ClockFunc func() time.Time

func (f ClockFunc) Now() time.Time {
	return f()
}
