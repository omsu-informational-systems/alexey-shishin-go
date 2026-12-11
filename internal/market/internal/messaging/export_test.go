package messaging

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
)

const EventTypeCandleClosed = eventTypeCandleClosed

func (s *CandleSource) DecodeMessage(msg *broker.Message) candles.Delivery {
	return s.decode(msg)
}
