package vwap

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

const (
	positionSideLong  = "LONG"
	positionSideShort = "SHORT"
	positionSideFlat  = "FLAT"
)

func positionSide(lots int) string {
	switch {
	case lots > 0:
		return positionSideLong
	case lots < 0:
		return positionSideShort
	default:
		return positionSideFlat
	}
}

func closingSignal(lots int) strategy.Signal {
	switch {
	case lots > 0:
		return strategy.SignalSell
	case lots < 0:
		return strategy.SignalBuy
	default:
		return ""
	}
}

func closingQuantity(lots int) int {
	if lots < 0 {
		return -lots
	}

	return lots
}
