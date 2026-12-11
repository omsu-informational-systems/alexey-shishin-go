package messaging_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
)

func testEnvelopeFactory() events.EnvelopeFactory {
	return events.EnvelopeFactory{Clock: clock.System(), IDs: ids.SystemSource{}}
}

type fakeRawProducer struct {
	mu       sync.Mutex
	produced []events.Envelope
	topics   []string
	keys     []string
	err      error
}

func (p *fakeRawProducer) Produce(_ context.Context, topic, key string, event events.Envelope) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.produced = append(p.produced, event)
	p.topics = append(p.topics, topic)
	p.keys = append(p.keys, key)

	return p.err
}

func TestNewRegistrationPublisherRejectsNilProducer(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewRegistrationPublisher(nil, testEnvelopeFactory()); err == nil {
		t.Fatal("expected an error for a nil producer")
	}
}

func TestNewRegistrationPublisherRejectsNilEnvelopes(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewRegistrationPublisher(&fakeRawProducer{}, nil); err == nil {
		t.Fatal("expected an error for a nil envelope factory")
	}
}

func TestRegistrationPublisherPublishBuildsEnvelopeAndReturnsEventID(t *testing.T) {
	t.Parallel()

	producer := &fakeRawProducer{}
	publisher := &messaging.RegistrationPublisher{Producer: producer, Envelopes: testEnvelopeFactory()}

	description := "test"
	request := registration.RegistrationRequest{
		SecretKey:    "secret",
		AccountID:    "acc-1",
		AccountName:  "name",
		GroupID:      "group-1",
		StrategyID:   "strategy-1",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
		Description:  &description,
	}

	eventID, err := publisher.Publish(context.Background(), "account.registration.request", "acc-1", "corr-1", request)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if eventID == "" {
		t.Fatalf("expected a non-empty eventID")
	}

	producer.mu.Lock()
	defer producer.mu.Unlock()

	if len(producer.produced) != 1 {
		t.Fatalf("expected exactly one produced envelope, got %d", len(producer.produced))
	}

	env := producer.produced[0]
	if env.EventID != eventID {
		t.Fatalf("expected the returned eventID to match the envelope, got %q vs %q", eventID, env.EventID)
	}

	if env.EventType != registration.EventTypeRegistrationRequest {
		t.Fatalf("unexpected eventType %q", env.EventType)
	}

	if env.CorrelationID != "corr-1" {
		t.Fatalf("unexpected correlationID %q", env.CorrelationID)
	}

	var payload registrationevents.RegistrationRequestPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}

	if payload.SecretKey != "secret" || payload.AccountID != "acc-1" || payload.Description == nil || *payload.Description != "test" {
		t.Fatalf("unexpected payload: %+v", payload)
	}

	if producer.topics[0] != "account.registration.request" || producer.keys[0] != "acc-1" {
		t.Fatalf("unexpected topic/key: %q/%q", producer.topics[0], producer.keys[0])
	}
}

func TestRegistrationPublisherPublishPropagatesProducerError(t *testing.T) {
	t.Parallel()

	producer := &fakeRawProducer{err: errDummy}
	publisher := &messaging.RegistrationPublisher{Producer: producer, Envelopes: testEnvelopeFactory()}

	_, err := publisher.Publish(context.Background(), "topic", "key", "corr", registration.RegistrationRequest{})
	if !errors.Is(err, errDummy) {
		t.Fatalf("expected the producer error to propagate, got %v", err)
	}
}

var errDummy = dummyError{}

type dummyError struct{}

func (dummyError) Error() string { return "dummy produce error" }
