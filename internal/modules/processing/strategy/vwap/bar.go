package vwap

import (
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

const typicalPriceComponents = 3.0

type bar struct {
	candleTime   time.Time
	typicalPrice float64
	close        float64
	volume       float64
}

func barFrom(candleTime time.Time, ohlc market.OHLC) bar {
	return bar{
		candleTime:   candleTime,
		typicalPrice: (ohlc.High + ohlc.Low + ohlc.Close) / typicalPriceComponents,
		close:        ohlc.Close,
		volume:       ohlc.Volume,
	}
}
