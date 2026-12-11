package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
)

type fakeRawConsumer struct {
	mu          sync.Mutex
	queue       []broker.Message
	fetchErr    error
	commits     []broker.Message
	primedMsg   *broker.Message
	readyResult bool
}

func (c *fakeRawConsumer) Fetch(_ context.Context) (broker.Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.fetchErr != nil {
		return broker.Message{}, c.fetchErr
	}

	if len(c.queue) == 0 {
		return broker.Message{}, errors.New("no more fake messages queued")
	}

	msg := c.queue[0]
	c.queue = c.queue[1:]

	return msg, nil
}

func (c *fakeRawConsumer) Commit(_ context.Context, msg broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.commits = append(c.commits, msg)

	return nil
}

func (c *fakeRawConsumer) Prime(_ context.Context) (broker.Message, bool) {
	if c.primedMsg != nil {
		return *c.primedMsg, true
	}

	return broker.Message{}, false
}

func (c *fakeRawConsumer) Ready() bool { return c.readyResult }

func encodeResultMessage(t *testing.T, causationID, accountID string, status registrationevents.RegistrationStatus) broker.Message {
	t.Helper()

	payload := registrationevents.RegistrationResultPayload{AccountID: accountID, Status: status}
	env := eventstest.NewEnvelope(registration.EventTypeRegistrationResult, "corr-x", "platform", &causationID, payload)

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture envelope: %v", err)
	}

	return broker.Message{Topic: "account.registration.result", Value: raw}
}

func encodeEnvelopeMessage(t *testing.T, env *events.Envelope) broker.Message {
	t.Helper()

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture envelope: %v", err)
	}

	return broker.Message{Topic: "account.registration.result", Value: raw}
}

func TestNewRegistrationSourceRejectsNilConsumer(t *testing.T) {
	t.Parallel()

	if _, err := messaging.NewRegistrationSource(nil, nil); err == nil {
		t.Fatal("expected an error for a nil consumer")
	}
}

func TestRegistrationSourceFetchSkipsMalformedEnvelopeAndReturnsFirstValidReply(t *testing.T) {
	t.Parallel()

	malformedEnvelope := broker.Message{Value: []byte("not-json")}
	wrongEventTypeEnv := eventstest.NewEnvelope("account.registration.request", "corr-x", "platform", nil, registrationevents.RegistrationResultPayload{AccountID: "acc-1", Status: registrationevents.RegistrationStatusRegistered})
	wrongEventType := encodeEnvelopeMessage(t, &wrongEventTypeEnv)
	malformedPayloadEnv := eventstest.NewEnvelope(registration.EventTypeRegistrationResult, "corr-x", "platform", nil, "not-an-object")
	malformedPayload := encodeEnvelopeMessage(t, &malformedPayloadEnv)
	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)

	rawConsumer := &fakeRawConsumer{queue: []broker.Message{malformedEnvelope, wrongEventType, malformedPayload, validMessage}}

	var logs bytes.Buffer

	source := &messaging.RegistrationSource{Consumer: rawConsumer, Logger: slog.New(slog.NewTextHandler(&logs, nil))}

	reply, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if reply.AccountID != "acc-1" || reply.CausationID != "event-1" || reply.Status != registration.StatusRegistered {
		t.Fatalf("unexpected reply: %+v", reply)
	}

	logged := logs.String()
	if !strings.Contains(logged, "envelope decode failed") {
		t.Fatalf("expected a decode-failure warning, got: %s", logged)
	}

	if !strings.Contains(logged, "payload decode failed") {
		t.Fatalf("expected a payload-decode-failure warning, got: %s", logged)
	}
}

func TestRegistrationSourceFetchPropagatesUnderlyingError(t *testing.T) {
	t.Parallel()

	rawConsumer := &fakeRawConsumer{fetchErr: context.DeadlineExceeded}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	_, err := source.Fetch(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the underlying fetch error to propagate, got %v", err)
	}
}

func TestRegistrationSourceCommitDelegatesToReply(t *testing.T) {
	t.Parallel()

	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)
	rawConsumer := &fakeRawConsumer{queue: []broker.Message{validMessage}}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	reply, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := source.Commit(context.Background(), reply); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	rawConsumer.mu.Lock()
	defer rawConsumer.mu.Unlock()

	if len(rawConsumer.commits) != 1 || !bytes.Equal(rawConsumer.commits[0].Value, validMessage.Value) {
		t.Fatalf("expected the underlying message to be committed, got %d commits", len(rawConsumer.commits))
	}
}

func TestRegistrationSourcePrimeIsOnePassAndDiscardsMalformedMessage(t *testing.T) {
	t.Parallel()

	malformed := broker.Message{Value: []byte("not-json")}
	rawConsumer := &fakeRawConsumer{primedMsg: &malformed}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	_, ok := source.Prime(context.Background())
	if ok {
		t.Fatalf("expected Prime to discard a malformed primed message")
	}
}

func TestRegistrationSourcePrimeReturnsValidReply(t *testing.T) {
	t.Parallel()

	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)
	rawConsumer := &fakeRawConsumer{primedMsg: &validMessage}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	reply, ok := source.Prime(context.Background())
	if !ok {
		t.Fatalf("expected Prime to return the valid message")
	}

	if reply.AccountID != "acc-1" || reply.CausationID != "event-1" {
		t.Fatalf("unexpected reply: %+v", reply)
	}
}

func TestRegistrationSourceReady(t *testing.T) {
	t.Parallel()

	rawConsumer := &fakeRawConsumer{readyResult: true}

	source := &messaging.RegistrationSource{Consumer: rawConsumer}
	if !source.Ready() {
		t.Fatalf("expected Ready to delegate to the underlying consumer")
	}
}
