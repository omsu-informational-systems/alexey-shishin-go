package markettest

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candles"
)

func NewStats() market.CandleStats {
	return candles.NewStats()
}
