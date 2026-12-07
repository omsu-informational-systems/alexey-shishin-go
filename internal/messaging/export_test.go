package messaging

import (
	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/candles"
)

const EventTypeCandleClosed = eventTypeCandleClosed

func (s *CandleSource) DecodeMessage(msg *broker.Message) candles.Delivery {
	return s.decode(msg)
}
