package heartbeat

import (
	"context"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

const (
	eventTypeHeartbeat    = "account.service.heartbeat"
	defaultHeartbeatEvery = 5 * time.Second
)

type publisher interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type candleCounters interface {
	ProcessedCandles() int
	LastProcessedSequenceNumber() *int
}

type recommendationCounter interface {
	PublishedRecommendations() int
}

type Heartbeat struct {
	Producer        publisher
	Topic           string
	Identity        account.Identity
	InstanceID      string
	StartedAt       time.Time
	Interval        time.Duration
	Candles         candleCounters
	Recommendations recommendationCounter
	Metadata        map[string]string
	Logger          *slog.Logger

	newTicker func(time.Duration) (<-chan time.Time, func())
}

func (h *Heartbeat) log() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}
	return slog.Default()
}

func (h *Heartbeat) Run(ctx context.Context) {
	interval := h.Interval
	if interval <= 0 {
		interval = defaultHeartbeatEvery
	}

	ticks, stop := h.tickerFor(interval)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			h.send(ctx)
		}
	}
}

func (h *Heartbeat) tickerFor(interval time.Duration) (<-chan time.Time, func()) {
	if h.newTicker != nil {
		return h.newTicker(interval)
	}
	ticker := time.NewTicker(interval)
	return ticker.C, ticker.Stop
}

func (h *Heartbeat) send(ctx context.Context) {
	payload := events.HeartbeatPayload{
		SecretKey:   h.Identity.SecretKey,
		AccountID:   h.Identity.AccountID,
		GroupID:     h.Identity.GroupID,
		StrategyID:  h.Identity.StrategyID,
		ServiceName: h.Identity.ServiceName,
		InstanceID:  h.InstanceID,
		Status:      events.HeartbeatStatusUp,
		StartedAt:   h.StartedAt,
		SentAt:      time.Now().UTC(),
		Metadata:    h.Metadata,
	}
	if h.Candles != nil {
		payload.ProcessedCandles = h.Candles.ProcessedCandles()
		payload.LastProcessedSequenceNumber = h.Candles.LastProcessedSequenceNumber()
	}
	if h.Recommendations != nil {
		payload.PublishedRecommendations = h.Recommendations.PublishedRecommendations()
	}

	envelope := events.NewEnvelope(eventTypeHeartbeat, events.NewUUIDv4(), h.Identity.ServiceName, nil, payload)

	if err := h.Producer.Produce(ctx, h.Topic, h.Identity.AccountID, envelope); err != nil {
		h.log().Warn("heartbeat publish failed", "error", err.Error())
	}
}
