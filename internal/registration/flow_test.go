package registration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/health"
)

type fakeProducer struct {
	mu        sync.Mutex
	produced  []events.Envelope
	topics    []string
	keys      []string
	failFor   int
	signal    chan events.Envelope
	produceFn func(topic, key string, event events.Envelope) error
}

func (p *fakeProducer) Produce(ctx context.Context, topic, key string, event events.Envelope) error {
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
	if p.produceFn != nil {
		return p.produceFn(topic, key, event)
	}
	return nil
}

func (p *fakeProducer) Close() error { return nil }

func (p *fakeProducer) producedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.produced)
}

func waitFor(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %v", timeout)
		}
		time.Sleep(time.Millisecond)
	}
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

type fakeConsumer struct {
	mu          sync.Mutex
	ready       bool
	readyAfter  int
	readyChecks int
	readyCalls  int
	queue       []broker.Message
	msgs        chan broker.Message
	fetchErr    error
	commits     []broker.Message
	commitErr   error
	fetchCalls  int
	primeCalls  int
	primedMsg   *broker.Message
}

func (c *fakeConsumer) Fetch(ctx context.Context) (broker.Message, error) {
	if c.msgs != nil {
		select {
		case msg := <-c.msgs:
			return msg, nil
		case <-ctx.Done():
			return broker.Message{}, ctx.Err()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fetchCalls++
	if c.fetchErr != nil {
		err := c.fetchErr
		c.fetchErr = nil
		return broker.Message{}, err
	}
	if len(c.queue) == 0 {
		return broker.Message{}, errors.New("no more fake messages queued")
	}
	msg := c.queue[0]
	c.queue = c.queue[1:]
	return msg, nil
}

func (c *fakeConsumer) Prime(ctx context.Context) (broker.Message, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.primeCalls++
	if c.primedMsg != nil {
		return *c.primedMsg, true
	}
	return broker.Message{}, false
}

func (c *fakeConsumer) Commit(ctx context.Context, msg broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commits = append(c.commits, msg)
	return c.commitErr
}

func (c *fakeConsumer) readyCheckCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readyCalls
}

func (c *fakeConsumer) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.readyCalls++
	if !c.ready && c.readyAfter > 0 {
		c.readyChecks++
		c.ready = c.readyChecks > c.readyAfter
	}
	return c.ready
}

func (c *fakeConsumer) Close() error { return nil }

type flowOutcome struct {
	result Result
	err    error
}

func runFlow(ctx context.Context, flow *Flow) <-chan flowOutcome {
	out := make(chan flowOutcome, 1)
	go func() {
		result, err := flow.Run(ctx)
		out <- flowOutcome{result: result, err: err}
	}()
	return out
}

func awaitOutcome(t *testing.T, out <-chan flowOutcome) flowOutcome {
	t.Helper()
	select {
	case outcome := <-out:
		return outcome
	case <-time.After(10 * time.Second):
		t.Fatalf("flow did not finish")
		return flowOutcome{}
	}
}

func testIdentity() account.Identity {
	return account.Identity{
		SecretKey:    "secret",
		AccountID:    "acc-1",
		AccountName:  "vwap-account",
		GroupID:      "group-1",
		StrategyID:   "strategy-1",
		StrategyName: "vwap-reversion",
		ServiceName:  "vwap-reversion",
	}
}

func encodeResult(t *testing.T, causationID, accountID string, status events.RegistrationStatus, reason string) broker.Message {
	t.Helper()
	payload := events.RegistrationResultPayload{
		AccountID: accountID,
		Status:    status,
		Reason:    reason,
	}
	env := events.NewEnvelope(eventTypeRegistrationResult, "corr-x", "platform", &causationID, payload)
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture envelope: %v", err)
	}
	return broker.Message{Topic: "account.registration.result", Value: raw}
}

func encodeEnvelope(t *testing.T, env events.Envelope) broker.Message {
	t.Helper()
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture envelope: %v", err)
	}
	return broker.Message{Topic: "account.registration.result", Value: raw}
}

func assertOnlyCommitted(t *testing.T, consumer *fakeConsumer, want broker.Message) {
	t.Helper()
	consumer.mu.Lock()
	defer consumer.mu.Unlock()
	if len(consumer.commits) != 1 {
		t.Fatalf("expected exactly one commit (our own message), got %d commits", len(consumer.commits))
	}
	if string(consumer.commits[0].Value) != string(want.Value) {
		t.Fatalf("expected the committed message to be our own, got %s", consumer.commits[0].Value)
	}
}

func baseFlow(producer *fakeProducer, consumer *fakeConsumer) *Flow {
	return &Flow{
		Producer:              producer,
		Consumer:              consumer,
		Identity:              testIdentity(),
		RequestTopic:          "account.registration.request",
		ResultTopic:           "account.registration.result",
		Health:                NewHealthChecker(),
		ReadinessPollInterval: time.Millisecond,
		ReadinessTimeout:      50 * time.Millisecond,
	}
}

func TestFlowWaitsForReadinessBeforePublishing(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: false}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		_, _ = flow.Run(ctx)
		close(done)
	}()

	waitFor(t, func() bool { return consumer.readyCheckCount() > 0 }, 2*time.Second)
	if producer.producedCount() != 0 {
		t.Fatalf("expected no publish before consumer became ready")
	}

	consumer.mu.Lock()
	consumer.ready = true
	consumer.mu.Unlock()
	waitFor(t, func() bool { return producer.producedCount() == 1 }, 2*time.Second)

	cancel()
	<-done
}

func TestFlowRegisteredPathMarksHealthUPAndStartsNothingElse(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: true}
	flow := baseFlow(producer, consumer)
	var logs bytes.Buffer
	flow.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	var resultMsg broker.Message

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	if len(producer.produced) != 1 {
		producer.mu.Unlock()
		t.Fatalf("expected exactly one published request")
	}
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	resultMsg = encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRegistered, "")
	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, resultMsg)
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)
	res, err := got.result, got.err
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED, got %s", res.Status)
	}

	status, _ := flow.Health.Check(context.Background())
	if status != health.StatusUP {
		t.Fatalf("expected registration health UP, got %s", status)
	}

	out := logs.String()
	if !strings.Contains(out, "registration succeeded") || !strings.Contains(out, "accountId="+flow.Identity.AccountID) {
		t.Fatalf("expected success log with accountId, got: %s", out)
	}
	if strings.Contains(out, flow.Identity.SecretKey) {
		t.Fatalf("log leaks secret key")
	}

	consumer.mu.Lock()
	commitCount := len(consumer.commits)
	consumer.mu.Unlock()
	if commitCount != 1 {
		t.Fatalf("expected exactly one commit for the matching message, got %d", commitCount)
	}
}

func TestFlowRejectedPathMarksHealthDownWithReason(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRejected, "duplicate accountId"))
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)
	res, err := got.result, got.err
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != events.RegistrationStatusRejected {
		t.Fatalf("expected REJECTED, got %s", res.Status)
	}
	if res.Reason != "duplicate accountId" {
		t.Fatalf("expected reason to be carried, got %q", res.Reason)
	}

	status, details := flow.Health.Check(context.Background())
	if status != health.StatusDOWN {
		t.Fatalf("expected registration health DOWN, got %s", status)
	}
	if details != "duplicate accountId" {
		t.Fatalf("expected details to carry the rejection reason, got %q", details)
	}

	consumer.mu.Lock()
	commitCount := len(consumer.commits)
	consumer.mu.Unlock()
	if commitCount != 1 {
		t.Fatalf("expected exactly one commit for the rejecting message, got %d", commitCount)
	}
}

func TestFlowDoesNotCommitForeignMessagesAndCommitsOnlyOwn(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	otherStudentsResult := encodeResult(t, "someone-elses-event-id", "acc-999", events.RegistrationStatusRegistered, "")
	ourResult := encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, otherStudentsResult, ourResult)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowDoesNotCommitIrrelevantMessages(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	malformedEnvelope := broker.Message{Value: []byte("not-json")}
	wrongEventType := encodeEnvelope(t, events.NewEnvelope("account.registration.request", "corr-x", "platform", &requestEventID, events.RegistrationResultPayload{
		AccountID: "acc-1",
		Status:    events.RegistrationStatusRegistered,
	}))
	malformedPayload := encodeEnvelope(t, events.NewEnvelope(eventTypeRegistrationResult, "corr-x", "platform", &requestEventID, "not-an-object"))
	foreignAccountOurCausation := encodeResult(t, requestEventID, "acc-999", events.RegistrationStatusRegistered, "")
	ourAccountForeignCausation := encodeResult(t, "someone-elses-event-id", "acc-1", events.RegistrationStatusRegistered, "")
	missingCausation := encodeEnvelope(t, events.NewEnvelope(eventTypeRegistrationResult, "corr-x", "platform", nil, events.RegistrationResultPayload{
		AccountID: "acc-1",
		Status:    events.RegistrationStatusRegistered,
	}))
	unknownStatus := encodeResult(t, requestEventID, "acc-1", events.RegistrationStatus("PENDING"), "")
	ourResult := encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue,
		malformedEnvelope,
		wrongEventType,
		malformedPayload,
		foreignAccountOurCausation,
		ourAccountForeignCausation,
		missingCausation,
		unknownStatus,
		ourResult,
	)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowSkipsWithoutCommitAForeignMessagePickedUpDuringPriming(t *testing.T) {
	producer := &fakeProducer{}
	preExisting := encodeResult(t, "unrelated-event-id", "acc-999", events.RegistrationStatusRegistered, "")
	consumer := &fakeConsumer{ready: true, primedMsg: &preExisting}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	ourResult := encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRegistered, "")
	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, ourResult)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != events.RegistrationStatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowRetriesOnTransientFetchErrorWithoutCrashing(t *testing.T) {
	producer := &fakeProducer{}
	consumer := &fakeConsumer{ready: true, fetchErr: errors.New("broker unavailable")}
	flow := baseFlow(producer, consumer)
	flow.ReadinessTimeout = 50 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	resultCh := make(chan Result, 1)
	go func() {
		res, _ := flow.Run(ctx)
		resultCh <- res
	}()

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].EventID
	producer.mu.Unlock()

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, encodeResult(t, requestEventID, "acc-1", events.RegistrationStatusRegistered, ""))
	consumer.mu.Unlock()

	select {
	case res := <-resultCh:
		if res.Status != events.RegistrationStatusRegistered {
			t.Fatalf("expected eventual REGISTERED after transient error, got %s", res.Status)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("flow did not recover from a transient fetch error in time")
	}
}
