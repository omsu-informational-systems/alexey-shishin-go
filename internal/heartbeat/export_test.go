package heartbeat

import (
	"context"
	"time"
)

const EventTypeHeartbeat = eventTypeHeartbeat

type CandleCounters = candleCounters

func (h *Heartbeat) TestSend(ctx context.Context) {
	h.send(ctx)
}

type TickerHandle = tickerHandle

func NewTickerHandle(ticks <-chan time.Time, stop func()) TickerHandle {
	return tickerHandle{ticks: ticks, stop: stop}
}

func (h *Heartbeat) SetNewTicker(f func(time.Duration) TickerHandle) {
	h.newTicker = f
}
