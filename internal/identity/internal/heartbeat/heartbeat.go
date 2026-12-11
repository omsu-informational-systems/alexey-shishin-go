package heartbeat

import (
	"context"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
)

const (
	eventTypeHeartbeat    = "account.service.heartbeat"
	defaultHeartbeatEvery = 5 * time.Second
)

type publisher interface {
	Produce(ctx context.Context, topic, key string, event events.Envelope) error
}

type envelopeFactory interface {
	New(eventType, correlationID, producer string, causationID *string, payload any) events.Envelope
}

type idSource interface {
	NewID() string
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
	Clock           clock.Clock
	Envelopes       envelopeFactory
	IDs             idSource

	newTicker func(time.Duration) tickerHandle
}

func (h *Heartbeat) log() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}

	return slog.Default()
}

func (h *Heartbeat) clockOrDefault() clock.Clock {
	if h.Clock != nil {
		return h.Clock
	}

	return clock.System()
}

func (h *Heartbeat) now() time.Time {
	return h.clockOrDefault().Now()
}

func (h *Heartbeat) envelopeFactoryOrDefault() envelopeFactory {
	if h.Envelopes != nil {
		return h.Envelopes
	}

	return events.EnvelopeFactory{Clock: h.clockOrDefault(), IDs: h.idSourceOrDefault()}
}

func (h *Heartbeat) idSourceOrDefault() idSource {
	if h.IDs != nil {
		return h.IDs
	}

	return systemIDSource{}
}

type systemIDSource struct{}

func (systemIDSource) NewID() string {
	return ids.NewV4()
}

func (h *Heartbeat) Run(ctx context.Context) {
	interval := h.Interval
	if interval <= 0 {
		interval = defaultHeartbeatEvery
	}

	ticker := h.tickerFor(interval)
	defer ticker.stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.ticks:
			h.send(ctx)
		}
	}
}

type tickerHandle struct {
	ticks <-chan time.Time
	stop  func()
}

func (h *Heartbeat) tickerFor(interval time.Duration) tickerHandle {
	if h.newTicker != nil {
		return h.newTicker(interval)
	}

	ticker := time.NewTicker(interval)

	return tickerHandle{ticks: ticker.C, stop: ticker.Stop}
}

func (h *Heartbeat) send(ctx context.Context) {
	payload := heartbeatevents.HeartbeatPayload{
		SecretKey:   h.Identity.SecretKey(),
		AccountID:   h.Identity.AccountID(),
		GroupID:     h.Identity.GroupID(),
		StrategyID:  h.Identity.StrategyID(),
		ServiceName: h.Identity.ServiceName(),
		InstanceID:  h.InstanceID,
		Status:      heartbeatevents.HeartbeatStatusUp,
		StartedAt:   h.StartedAt,
		SentAt:      h.now().UTC(),
		Metadata:    h.Metadata,
	}
	if h.Candles != nil {
		payload.ProcessedCandles = h.Candles.ProcessedCandles()
		payload.LastProcessedSequenceNumber = h.Candles.LastProcessedSequenceNumber()
	}

	if h.Recommendations != nil {
		payload.PublishedRecommendations = h.Recommendations.PublishedRecommendations()
	}

	envelope := h.envelopeFactoryOrDefault().New(
		eventTypeHeartbeat,
		h.idSourceOrDefault().NewID(),
		h.Identity.ServiceName(),
		nil,
		payload,
	)

	if err := h.Producer.Produce(ctx, h.Topic, h.Identity.AccountID(), envelope); err != nil {
		h.log().Warn("heartbeat publish failed", "error", err.Error())
	}
}
