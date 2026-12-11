package strategy

import "github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"

type HoldStrategy struct{}

func (HoldStrategy) Advance(market.Candle) Decision {
	reason := "базовая версия сервиса не принимает торговых решений, всегда HOLD"

	d, err := NewHold(DataQualityOK, reason, "", Diagnostics{})
	if err != nil {
		panic(err)
	}

	return d
}
