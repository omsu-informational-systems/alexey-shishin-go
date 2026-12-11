package strategy

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
)

type State interface {
	StrategyName() string
}

type StateSnapshot struct {
	Key      market.SeriesKey
	Strategy string
	State    State
}
