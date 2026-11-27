package registration

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/health"
)

func newBlockingConsumer(readyAfter int) *fakeConsumer {
	return &fakeConsumer{
		ready:      readyAfter == 0,
		readyAfter: readyAfter,
		msgs:       make(chan broker.Message, 16),
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func fastRetryFlow(producer *fakeProducer, consumer *fakeConsumer, logs *lockedBuffer) *Flow {
	flow := baseFlow(producer, consumer)
	flow.Logger = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	flow.ReadinessPollInterval = time.Millisecond
	flow.ReadinessTimeout = 5 * time.Millisecond
	flow.RetryBackoffMin = time.Millisecond
	flow.RetryBackoffMax = time.Millisecond
	flow.AwaitLogInterval = 2 * time.Millisecond
	flow.ResendInterval = 6 * time.Millisecond
	return flow
}

func replyTo(t *testing.T, consumer *fakeConsumer, requestEventID string, status events.RegistrationStatus, reason string) broker.Message {
	t.Helper()
	msg := encodeResult(t, requestEventID, "acc-1", status, reason)
	consumer.msgs <- msg
	return msg
}

func TestFlowRetriesAfterReadinessTimeoutAndRegistersOnSecondPass(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(40)
	producer := &fakeProducer{}
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		replyTo(t, consumer, event.EventID, events.RegistrationStatusRegistered, "")
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if outcome.err != nil {
		t.Fatalf("expected the readiness timeout to be retried, got error %v", outcome.err)
	}
	if outcome.result.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED, got %s", outcome.result.Status)
	}
	if !strings.Contains(logs.String(), "registration attempt failed, retrying") || !strings.Contains(logs.String(), "not ready") {
		t.Fatalf("expected a logged readiness failure before the successful pass, got: %s", logs.String())
	}

	producer.mu.Lock()
	published := len(producer.produced)
	producer.mu.Unlock()
	if published != 1 {
		t.Fatalf("expected the request to be published only once the reader was ready, got %d", published)
	}

	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if consumer.primeCalls != 1 {
		t.Fatalf("expected the reader to be primed once across retries, got %d", consumer.primeCalls)
	}
}

func TestFlowRetriesAfterProduceFailureAndRegisters(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	calls := 0
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		calls++
		if calls == 1 {
			return errors.New("broker unavailable")
		}
		replyTo(t, consumer, event.EventID, events.RegistrationStatusRegistered, "")
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if outcome.err != nil {
		t.Fatalf("expected the produce failure to be retried, got error %v", outcome.err)
	}
	if outcome.result.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED, got %s", outcome.result.Status)
	}
	if calls != 2 {
		t.Fatalf("expected 2 publish attempts, got %d", calls)
	}
	if !strings.Contains(logs.String(), "publish request") {
		t.Fatalf("expected the publish failure to be logged, got: %s", logs.String())
	}
}

func TestFlowKeepsRetryingUntilContextIsDone(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	calls := 0
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		calls++
		if calls == 4 {
			cancel()
		}
		return errors.New("broker unavailable")
	}
	flow := fastRetryFlow(producer, consumer, logs)

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if !errors.Is(outcome.err, context.Canceled) {
		t.Fatalf("expected context.Canceled once the context is done, got %v", outcome.err)
	}
	if calls != 4 {
		t.Fatalf("expected the flow to keep retrying until cancellation, got %d publish attempts", calls)
	}
}

func TestFlowDoesNotRetryOnRejected(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		replyTo(t, consumer, event.EventID, events.RegistrationStatusRejected, "duplicate accountId")
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if outcome.err != nil {
		t.Fatalf("REJECTED is a result, not an error: got %v", outcome.err)
	}
	if outcome.result.Status != events.RegistrationStatusRejected || outcome.result.Reason != "duplicate accountId" {
		t.Fatalf("unexpected result %+v", outcome.result)
	}

	producer.mu.Lock()
	published := len(producer.produced)
	producer.mu.Unlock()
	if published != 1 {
		t.Fatalf("expected no retry after REJECTED, got %d publishes", published)
	}

	status, details := flow.Health.Check(context.Background())
	if status != health.StatusDOWN || details != "duplicate accountId" {
		t.Fatalf("expected health DOWN with the reason, got %s %q", status, details)
	}
}

func TestFlowLogsSentRequestWithoutSecretKey(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	var requestEventID string
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		requestEventID = event.EventID
		replyTo(t, consumer, event.EventID, events.RegistrationStatusRegistered, "")
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)
	flow.Identity.SecretKey = "s3cr3t-value-xyz"

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	awaitOutcome(t, runFlow(ctx, flow))

	logged := logs.String()
	var sentLine string
	for _, line := range strings.Split(logged, "\n") {
		if strings.Contains(line, "registration request sent") {
			sentLine = line
		}
	}
	if sentLine == "" {
		t.Fatalf("expected an Info line about the sent request, got: %s", logged)
	}
	for _, want := range []string{requestEventID, `"correlationId"`, `"accountId":"acc-1"`, `"topic":"account.registration.request"`, `"level":"INFO"`} {
		if !strings.Contains(sentLine, want) {
			t.Fatalf("expected %s in the sent-request log line, got: %s", want, sentLine)
		}
	}
	if strings.Contains(logged, "s3cr3t-value-xyz") {
		t.Fatalf("secretKey leaked into the logs: %s", logged)
	}
}

func TestFlowResendsRequestAndAcceptsLateAnswerToTheFirstOne(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	var firstEventID string
	var lateAnswer broker.Message
	calls := 0
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		calls++
		switch calls {
		case 1:
			firstEventID = event.EventID
		case 2:
			lateAnswer = replyTo(t, consumer, firstEventID, events.RegistrationStatusRegistered, "")
		}
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if outcome.err != nil {
		t.Fatalf("unexpected error %v", outcome.err)
	}
	if outcome.result.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected the late answer to the first request to be accepted, got %s", outcome.result.Status)
	}

	producer.mu.Lock()
	published := len(producer.produced)
	firstCorrelation := producer.produced[0].CorrelationID
	secondCorrelation := producer.produced[1].CorrelationID
	secondEventID := producer.produced[1].EventID
	producer.mu.Unlock()
	if published != 2 {
		t.Fatalf("expected exactly one resend, got %d publishes", published)
	}
	if secondEventID == firstEventID {
		t.Fatalf("expected the resent request to carry a fresh eventId")
	}
	if firstCorrelation != secondCorrelation {
		t.Fatalf("expected the resend to stay in the same correlation")
	}
	if !strings.Contains(logs.String(), "awaiting registration result") {
		t.Fatalf("expected the periodic awaiting log, got: %s", logs.String())
	}

	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if len(consumer.commits) != 1 || string(consumer.commits[0].Value) != string(lateAnswer.Value) {
		t.Fatalf("expected only the matching answer to be committed, got %d commits", len(consumer.commits))
	}
}

func TestFlowAcceptsAnswerToTheResentRequestAndIgnoresForeignOnes(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	calls := 0
	var ownAnswer broker.Message
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		calls++
		if calls == 2 {
			consumer.msgs <- encodeResult(t, "someone-elses-event-id", "acc-1", events.RegistrationStatusRegistered, "")
			ownAnswer = replyTo(t, consumer, event.EventID, events.RegistrationStatusRegistered, "")
		}
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	outcome := awaitOutcome(t, runFlow(ctx, flow))
	if outcome.err != nil || outcome.result.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED, got %+v err=%v", outcome.result, outcome.err)
	}

	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if len(consumer.commits) != 1 || string(consumer.commits[0].Value) != string(ownAnswer.Value) {
		t.Fatalf("expected only our own answer to be committed, got %d commits", len(consumer.commits))
	}
}

func TestFlowResendsWhileForeignResultsKeepArrivingFasterThanTheLogInterval(t *testing.T) {
	logs := &lockedBuffer{}
	consumer := newBlockingConsumer(0)
	producer := &fakeProducer{}
	resent := make(chan struct{})
	var secondEventID string
	calls := 0
	producer.produceFn = func(topic, key string, event events.Envelope) error {
		calls++
		if calls == 2 {
			secondEventID = event.EventID
			close(resent)
		}
		return nil
	}
	flow := fastRetryFlow(producer, consumer, logs)
	flow.AwaitLogInterval = time.Hour
	flow.ResendInterval = 20 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	outcome := runFlow(ctx, flow)
	foreign := encodeResult(t, "someone-elses-event-id", "acc-999", events.RegistrationStatusRegistered, "")

feed:
	for {
		select {
		case <-resent:
			break feed
		case <-ctx.Done():
			t.Fatalf("no resend while foreign results kept arriving: the wait is unbounded")
		case consumer.msgs <- foreign:
		}
	}

	ownAnswer := replyTo(t, consumer, secondEventID, events.RegistrationStatusRegistered, "")

	got := awaitOutcome(t, outcome)
	if got.err != nil || got.result.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED, got %+v err=%v", got.result, got.err)
	}
	if !strings.Contains(logs.String(), "awaiting registration result") {
		t.Fatalf("expected the awaiting log once the resend came due, got: %s", logs.String())
	}

	producer.mu.Lock()
	firstEventID := producer.produced[0].EventID
	producer.mu.Unlock()
	if firstEventID == secondEventID {
		t.Fatalf("expected the resent request to carry a fresh eventId")
	}

	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if len(consumer.commits) != 1 || string(consumer.commits[0].Value) != string(ownAnswer.Value) {
		t.Fatalf("expected only our own answer to be committed, got %d commits", len(consumer.commits))
	}
}
