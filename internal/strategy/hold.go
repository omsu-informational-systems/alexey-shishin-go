package strategy

import "github.com/omsu-informational-systems/alexey-shishin/internal/events"

type HoldStrategy struct{}

func (HoldStrategy) Decide(events.CandleClosedPayload) Decision {
	return Decision{
		Signal:            events.SignalHold,
		Confidence:        0,
		SuggestedQuantity: 0,
		DataQuality:       events.DataQualityOK,
		Reason:            "базовая версия сервиса не принимает торговых решений, всегда HOLD",
	}
}
