package messaging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/messaging"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker/brokertest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
)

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
	wrongEventType := brokertest.EnvelopeMessage(t, "account.registration.result", &wrongEventTypeEnv)
	malformedPayloadEnv := eventstest.NewEnvelope(registration.EventTypeRegistrationResult, "corr-x", "platform", nil, "not-an-object")
	malformedPayload := brokertest.EnvelopeMessage(t, "account.registration.result", &malformedPayloadEnv)
	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)

	rawConsumer := &brokertest.Consumer{Queue: []broker.Message{malformedEnvelope, wrongEventType, malformedPayload, validMessage}}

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

	rawConsumer := &brokertest.Consumer{FetchErr: context.DeadlineExceeded}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	_, err := source.Fetch(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the underlying fetch error to propagate, got %v", err)
	}
}

func TestRegistrationSourceCommitDelegatesToReply(t *testing.T) {
	t.Parallel()

	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)
	rawConsumer := &brokertest.Consumer{Queue: []broker.Message{validMessage}}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	reply, err := source.Fetch(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if err := source.Commit(context.Background(), reply); err != nil {
		t.Fatalf("unexpected commit error: %v", err)
	}

	if len(rawConsumer.Commits()) != 1 || !bytes.Equal(rawConsumer.Commits()[0].Value, validMessage.Value) {
		t.Fatalf("expected the underlying message to be committed, got %d commits", len(rawConsumer.Commits()))
	}
}

func TestRegistrationSourcePrimeIsOnePassAndDiscardsMalformedMessage(t *testing.T) {
	t.Parallel()

	malformed := broker.Message{Value: []byte("not-json")}
	rawConsumer := &brokertest.Consumer{Primed: &malformed}
	source := &messaging.RegistrationSource{Consumer: rawConsumer}

	_, ok := source.Prime(context.Background())
	if ok {
		t.Fatalf("expected Prime to discard a malformed primed message")
	}
}

func TestRegistrationSourcePrimeReturnsValidReply(t *testing.T) {
	t.Parallel()

	validMessage := encodeResultMessage(t, "event-1", "acc-1", registrationevents.RegistrationStatusRegistered)
	rawConsumer := &brokertest.Consumer{Primed: &validMessage}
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

	rawConsumer := &brokertest.Consumer{ReadyResult: true}

	source := &messaging.RegistrationSource{Consumer: rawConsumer}
	if !source.Ready() {
		t.Fatalf("expected Ready to delegate to the underlying consumer")
	}
}
