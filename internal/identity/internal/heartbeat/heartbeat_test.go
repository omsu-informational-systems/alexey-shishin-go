package heartbeat_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeat"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
)

type fakeCounters struct {
	processed int
	lastSeq   *int
}

func (c fakeCounters) ProcessedCandles() int             { return c.processed }
func (c fakeCounters) LastProcessedSequenceNumber() *int { return c.lastSeq }

type fakeRecommendations int

func (r fakeRecommendations) PublishedRecommendations() int { return int(r) }

type fakeProducer struct {
	mu       sync.Mutex
	produced []events.Envelope
	topics   []string
	keys     []string
	failFor  int
	signal   chan events.Envelope
}

func (p *fakeProducer) Produce(_ context.Context, topic, key string, event events.Envelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.produced = append(p.produced, event)
	p.topics = append(p.topics, topic)

	p.keys = append(p.keys, key)
	if p.signal != nil {
		p.signal <- event
	}

	if len(p.produced) <= p.failFor {
		return errors.New("broker unavailable")
	}

	return nil
}

func (p *fakeProducer) next(t *testing.T) events.Envelope {
	t.Helper()

	select {
	case event := <-p.signal:
		return event
	case <-time.After(5 * time.Second):
		t.Fatalf("event was not produced")

		return events.Envelope{}
	}
}

func testIdentity() account.Identity {
	return accounttest.IdentityWith(account.IdentitySpec{
		SecretKey:    "secret",
		AccountID:    "acc-1",
		AccountName:  "vwap-account",
		GroupID:      "group-1",
		StrategyID:   "strategy-1",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
	})
}

type manualTicker struct {
	ticks    chan time.Time
	interval chan time.Duration
	stopped  chan struct{}
}

func newManualTicker() *manualTicker {
	return &manualTicker{
		ticks:    make(chan time.Time),
		interval: make(chan time.Duration, 1),
		stopped:  make(chan struct{}),
	}
}

func (m *manualTicker) factory(d time.Duration) heartbeat.TickerHandle {
	m.interval <- d

	return heartbeat.NewTickerHandle(m.ticks, func() { close(m.stopped) })
}

func decodeHeartbeat(t *testing.T, env *events.Envelope) heartbeatevents.HeartbeatPayload {
	t.Helper()

	var payload heartbeatevents.HeartbeatPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode heartbeat payload: %v", err)
	}

	return payload
}

func TestHeartbeatSendUsesInjectedClockForSentAt(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{signal: make(chan events.Envelope, 16)}
	fixed := time.Date(2026, 12, 6, 15, 30, 0, 0, time.UTC)
	h := &heartbeat.Heartbeat{
		Producer: producer,
		Topic:    "account.service.heartbeat",
		Identity: testIdentity(),
		Clock:    clock.NewFake(fixed),
	}

	h.TestSend(context.Background())

	event := producer.next(t)

	payload := decodeHeartbeat(t, &event)
	if !payload.SentAt.Equal(fixed) {
		t.Fatalf("expected sentAt %v from the injected clock, got %v", fixed, payload.SentAt)
	}
}

type fixedEnvelopeFactory struct {
	eventID string
	at      time.Time
}

func (f fixedEnvelopeFactory) New(eventType, correlationID, producer string, causationID *string, payload any) events.Envelope {
	return events.Envelope{
		EventID:       f.eventID,
		EventType:     eventType,
		SchemaVersion: events.SchemaVersion,
		OccurredAt:    f.at,
		CorrelationID: correlationID,
		CausationID:   causationID,
		Producer:      producer,
		Payload:       payload,
	}
}

type fixedIDSource struct{ id string }

func (s fixedIDSource) NewID() string { return s.id }

func TestHeartbeatSendUsesInjectedEnvelopeFactoryAndIDSource(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{signal: make(chan events.Envelope, 16)}
	occurredAt := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	h := &heartbeat.Heartbeat{
		Producer:  producer,
		Topic:     "account.service.heartbeat",
		Identity:  testIdentity(),
		Envelopes: fixedEnvelopeFactory{eventID: "envelope-id-1", at: occurredAt},
		IDs:       fixedIDSource{id: "correlation-id-1"},
	}

	h.TestSend(context.Background())

	event := producer.next(t)
	if event.EventID != "envelope-id-1" {
		t.Fatalf("expected the injected envelope factory to supply eventId, got %q", event.EventID)
	}

	if !event.OccurredAt.Equal(occurredAt) {
		t.Fatalf("expected the injected envelope factory to supply occurredAt, got %v", event.OccurredAt)
	}

	if event.CorrelationID != "correlation-id-1" {
		t.Fatalf("expected the injected id source to supply correlationId, got %q", event.CorrelationID)
	}
}

func TestHeartbeatSendPublishesUPWithIdentityAndCounters(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{signal: make(chan events.Envelope, 16)}
	identity := testIdentity()
	startedAt := time.Date(2026, 11, 27, 9, 0, 0, 0, time.UTC)
	seq := 42
	h := &heartbeat.Heartbeat{
		Producer:        producer,
		Topic:           "account.service.heartbeat",
		Identity:        identity,
		InstanceID:      "instance-1",
		StartedAt:       startedAt,
		Candles:         fakeCounters{processed: 7, lastSeq: &seq},
		Recommendations: fakeRecommendations(3),
		Metadata:        map[string]string{"appVersion": "9.9.9"},
	}

	before := time.Now().UTC()

	h.TestSend(context.Background())

	after := time.Now().UTC()

	event := producer.next(t)
	if producer.topics[0] != "account.service.heartbeat" {
		t.Fatalf("unexpected topic %q", producer.topics[0])
	}

	if producer.keys[0] != identity.AccountID() {
		t.Fatalf("expected the accountId as the message key, got %q", producer.keys[0])
	}

	if event.EventType != heartbeat.EventTypeHeartbeat {
		t.Fatalf("unexpected event type %q", event.EventType)
	}

	if event.Producer != identity.ServiceName() {
		t.Fatalf("unexpected envelope producer %q", event.Producer)
	}

	payload := decodeHeartbeat(t, &event)
	if payload.Status != "UP" {
		t.Fatalf("expected status UP, got %q", payload.Status)
	}

	if payload.SecretKey != identity.SecretKey() || payload.AccountID != identity.AccountID() || payload.GroupID != identity.GroupID() ||
		payload.StrategyID != identity.StrategyID() || payload.ServiceName != identity.ServiceName() {
		t.Fatalf("identity fields are not carried: %+v", payload)
	}

	if payload.InstanceID != "instance-1" {
		t.Fatalf("unexpected instanceId %q", payload.InstanceID)
	}

	if !payload.StartedAt.Equal(startedAt) {
		t.Fatalf("expected startedAt %v, got %v", startedAt, payload.StartedAt)
	}

	if payload.SentAt.Before(before) || payload.SentAt.After(after) {
		t.Fatalf("expected sentAt between %v and %v, got %v", before, after, payload.SentAt)
	}

	if payload.ProcessedCandles != 7 {
		t.Fatalf("expected processedCandles 7, got %d", payload.ProcessedCandles)
	}

	if payload.PublishedRecommendations != 3 {
		t.Fatalf("expected publishedRecommendations 3 from the counter, got %d", payload.PublishedRecommendations)
	}

	raw, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	if !strings.Contains(string(raw), `"metadata":{"appVersion":"9.9.9"}`) {
		t.Fatalf("expected metadata with appVersion in the produced JSON, got %s", raw)
	}

	if payload.LastProcessedSequenceNumber == nil || *payload.LastProcessedSequenceNumber != 42 {
		t.Fatalf("expected lastProcessedSequenceNumber 42, got %v", payload.LastProcessedSequenceNumber)
	}
}

func TestHeartbeatSendKeepsSequenceNumberNullBeforeFirstCandle(t *testing.T) {
	t.Parallel()

	counterVariants := map[string]heartbeat.CandleCounters{
		"counters without candles": fakeCounters{},
		"no counters at all":       nil,
	}

	for name, counters := range counterVariants {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			producer := &fakeProducer{signal: make(chan events.Envelope, 16)}
			h := &heartbeat.Heartbeat{
				Producer:   producer,
				Topic:      "account.service.heartbeat",
				Identity:   testIdentity(),
				InstanceID: "instance-1",
				StartedAt:  time.Now().UTC(),
				Candles:    counters,
			}

			h.TestSend(context.Background())

			event := producer.next(t)

			payload := decodeHeartbeat(t, &event)
			if payload.ProcessedCandles != 0 {
				t.Fatalf("expected processedCandles 0, got %d", payload.ProcessedCandles)
			}

			if payload.LastProcessedSequenceNumber != nil {
				t.Fatalf("expected nil lastProcessedSequenceNumber, got %d", *payload.LastProcessedSequenceNumber)
			}

			raw, err := json.Marshal(event)
			if err != nil {
				t.Fatalf("marshal envelope: %v", err)
			}

			if !strings.Contains(string(raw), `"lastProcessedSequenceNumber":null`) {
				t.Fatalf("expected an explicit JSON null for lastProcessedSequenceNumber, got %s", raw)
			}
		})
	}
}

func TestHeartbeatRunUsesConfiguredIntervalAndPublishesOncePerTick(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{signal: make(chan events.Envelope, 16)}
	ticker := newManualTicker()
	h := &heartbeat.Heartbeat{
		Producer:   producer,
		Topic:      "account.service.heartbeat",
		Identity:   testIdentity(),
		InstanceID: "instance-1",
		StartedAt:  time.Now().UTC(),
		Interval:   3 * time.Second,
	}
	h.SetNewTicker(ticker.factory)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		h.Run(ctx)
		close(done)
	}()

	if got := <-ticker.interval; got != 3*time.Second {
		t.Fatalf("expected the configured interval, got %v", got)
	}

	ticker.ticks <- time.Now()

	producer.next(t)

	ticker.ticks <- time.Now()

	producer.next(t)

	cancel()
	<-done
	<-ticker.stopped

	producer.mu.Lock()
	defer producer.mu.Unlock()

	if len(producer.produced) != 2 {
		t.Fatalf("expected exactly one heartbeat per tick, got %d", len(producer.produced))
	}
}

func TestHeartbeatRunDefaultsIntervalToFiveSeconds(t *testing.T) {
	t.Parallel()

	ticker := newManualTicker()
	h := &heartbeat.Heartbeat{
		Producer: &fakeProducer{signal: make(chan events.Envelope, 16)},
		Identity: testIdentity(),
	}
	h.SetNewTicker(ticker.factory)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		h.Run(ctx)
		close(done)
	}()

	if got := <-ticker.interval; got != 5*time.Second {
		t.Fatalf("expected the 5s default interval, got %v", got)
	}

	cancel()
	<-done
}

func TestHeartbeatRunKeepsGoingAfterProduceFailure(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{signal: make(chan events.Envelope, 16), failFor: 1}
	ticker := newManualTicker()
	h := &heartbeat.Heartbeat{
		Producer:   producer,
		Topic:      "account.service.heartbeat",
		Identity:   testIdentity(),
		InstanceID: "instance-1",
		StartedAt:  time.Now().UTC(),
	}
	h.SetNewTicker(ticker.factory)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		h.Run(ctx)
		close(done)
	}()

	<-ticker.interval

	ticker.ticks <- time.Now()

	producer.next(t)

	ticker.ticks <- time.Now()

	second := producer.next(t)
	if second.EventType != heartbeat.EventTypeHeartbeat {
		t.Fatalf("expected the loop to publish again after a failure, got %q", second.EventType)
	}

	cancel()
	<-done
}

func TestHeartbeatRunReturnsWhenContextIsCancelled(t *testing.T) {
	t.Parallel()

	ticker := newManualTicker()
	h := &heartbeat.Heartbeat{
		Producer: &fakeProducer{signal: make(chan events.Envelope, 16)},
		Identity: testIdentity(),
	}
	h.SetNewTicker(ticker.factory)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		h.Run(ctx)
		close(done)
	}()

	<-ticker.interval

	cancel()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("Run did not return after the context was cancelled")
	}

	<-ticker.stopped
}
