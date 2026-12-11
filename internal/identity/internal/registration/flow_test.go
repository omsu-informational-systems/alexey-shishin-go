package registration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/account/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/identity/registration"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
)

var fakeFlowStart = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func pumpClock(f *clock.Fake, step time.Duration, stop <-chan struct{}) {
	for {
		select {
		case <-stop:
			return
		default:
		}

		f.BlockUntil(1)

		select {
		case <-stop:
			return
		default:
		}

		f.Advance(step)
	}
}

func startPump(flow *registration.Flow) func() {
	fake, ok := flow.Clock.(*clock.Fake)
	if !ok {
		return func() {}
	}

	stop := make(chan struct{})
	go pumpClock(fake, time.Millisecond, stop)

	var once sync.Once

	return func() { once.Do(func() { close(stop) }) }
}

type publishedEvent struct {
	eventID       string
	correlationID string
	request       registration.RegistrationRequest
}

type fakeProducer struct {
	mu        sync.Mutex
	produced  []publishedEvent
	topics    []string
	keys      []string
	failFor   int
	signal    chan publishedEvent
	publishFn func(topic, key, eventID string, request registration.RegistrationRequest) error
}

func (p *fakeProducer) Publish(_ context.Context, topic, key, correlationID string, request registration.RegistrationRequest) (string, error) {
	p.mu.Lock()
	idx := len(p.produced)
	eventID := ids.NewV4()
	pe := publishedEvent{eventID: eventID, correlationID: correlationID, request: request}
	p.produced = append(p.produced, pe)
	p.topics = append(p.topics, topic)
	p.keys = append(p.keys, key)
	p.mu.Unlock()

	if p.signal != nil {
		p.signal <- pe
	}

	p.mu.Lock()
	shouldFail := idx < p.failFor
	p.mu.Unlock()

	if shouldFail {
		return "", errors.New("broker unavailable")
	}

	if p.publishFn != nil {
		if err := p.publishFn(topic, key, eventID, request); err != nil {
			return "", err
		}
	}

	return eventID, nil
}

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

		runtime.Gosched()
	}
}

type fakeSource struct {
	mu          sync.Mutex
	ready       bool
	readyAfter  int
	readyChecks int
	readyCalls  int
	queue       []registration.Reply
	msgs        chan registration.Reply
	fetchErr    error
	commits     []registration.Reply
	commitErr   error
	fetchCalls  int
	primeCalls  int
	primedReply *registration.Reply
}

func (c *fakeSource) Fetch(ctx context.Context) (registration.Reply, error) {
	if c.msgs != nil {
		select {
		case reply := <-c.msgs:
			return reply, nil
		case <-ctx.Done():
			return registration.Reply{}, ctx.Err()
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.fetchCalls++
	if c.fetchErr != nil {
		err := c.fetchErr
		c.fetchErr = nil

		return registration.Reply{}, err
	}

	if len(c.queue) == 0 {
		return registration.Reply{}, errors.New("no more fake messages queued")
	}

	reply := c.queue[0]
	c.queue = c.queue[1:]

	return reply, nil
}

func (c *fakeSource) Prime(_ context.Context) (registration.Reply, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.primeCalls++
	if c.primedReply != nil {
		return *c.primedReply, true
	}

	return registration.Reply{}, false
}

func (c *fakeSource) Commit(_ context.Context, reply registration.Reply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.commits = append(c.commits, reply)

	return c.commitErr
}

func (c *fakeSource) readyCheckCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.readyCalls
}

func (c *fakeSource) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.readyCalls++
	if !c.ready && c.readyAfter > 0 {
		c.readyChecks++
		c.ready = c.readyChecks > c.readyAfter
	}

	return c.ready
}

type flowOutcome struct {
	result registration.Result
	err    error
}

func runFlow(ctx context.Context, flow *registration.Flow) <-chan flowOutcome {
	out := make(chan flowOutcome, 1)

	stopPump := startPump(flow)
	go func() {
		result, err := flow.Run(ctx)
		out <- flowOutcome{result: result, err: err}

		stopPump()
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

func fakeReply(causationID, accountID string, status registration.Status, reason string) registration.Reply {
	return registration.NewReply(accountID, causationID, status, reason, nil)
}

func assertOnlyCommitted(t *testing.T, source *fakeSource, want registration.Reply) {
	t.Helper()
	source.mu.Lock()
	defer source.mu.Unlock()

	if len(source.commits) != 1 {
		t.Fatalf("expected exactly one commit (our own message), got %d commits", len(source.commits))
	}

	got := source.commits[0]
	if got.AccountID != want.AccountID || got.CausationID != want.CausationID || got.Status != want.Status || got.Reason != want.Reason {
		t.Fatalf("expected the committed message to be our own, got %+v", got)
	}
}

type sequentialIDSource struct {
	mu   sync.Mutex
	next int
}

func (s *sequentialIDSource) NewID() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.next++

	return fmt.Sprintf("id-%d", s.next)
}

func baseFlow(producer *fakeProducer, consumer *fakeSource) *registration.Flow {
	return &registration.Flow{
		Producer:              producer,
		Consumer:              consumer,
		Identity:              testIdentity(),
		RequestTopic:          "account.registration.request",
		ResultTopic:           "account.registration.result",
		Health:                registration.NewHealthChecker(),
		ReadinessPollInterval: time.Millisecond,
		ReadinessTimeout:      50 * time.Millisecond,
		Clock:                 clock.NewFake(fakeFlowStart),
		IDs:                   &sequentialIDSource{},
	}
}

func TestFlowWaitsForReadinessBeforePublishing(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: false}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	stopPump := startPump(flow)
	done := make(chan struct{})

	go func() {
		_, _ = flow.Run(ctx)

		close(done)
		stopPump()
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
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true}
	flow := baseFlow(producer, consumer)

	var logs bytes.Buffer

	flow.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	if len(producer.produced) != 1 {
		producer.mu.Unlock()
		t.Fatalf("expected exactly one published request")
	}

	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	ourResult := fakeReply(requestEventID, "acc-1", registration.StatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, ourResult)
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)

	res, err := got.result, got.err
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res.Status != registration.StatusRegistered {
		t.Fatalf("expected REGISTERED, got %s", res.Status)
	}

	status := flow.Health.Check(context.Background()).Status
	if status != health.StatusUP {
		t.Fatalf("expected registration health UP, got %s", status)
	}

	out := logs.String()
	if !strings.Contains(out, "registration succeeded") || !strings.Contains(out, "accountId="+flow.Identity.AccountID()) {
		t.Fatalf("expected success log with accountId, got: %s", out)
	}

	if strings.Contains(out, flow.Identity.SecretKey()) {
		t.Fatalf("log leaks secret key")
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowRunUsesInjectedIDSourceForCorrelationID(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true}
	flow := baseFlow(producer, consumer)
	flow.IDs = &sequentialIDSource{next: 41}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	gotCorrelationID := producer.produced[0].correlationID
	producer.mu.Unlock()

	if gotCorrelationID != "id-42" {
		t.Fatalf("expected correlationId from the injected id source, got %q", gotCorrelationID)
	}

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, fakeReply(requestEventID, "acc-1", registration.StatusRegistered, ""))
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)
	if got.err != nil {
		t.Fatalf("unexpected error: %v", got.err)
	}

	cancel()
}

func TestFlowRejectedPathMarksHealthDownWithReason(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	ourResult := fakeReply(requestEventID, "acc-1", registration.StatusRejected, "duplicate accountId")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, ourResult)
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)

	res, err := got.result, got.err
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if res.Status != registration.StatusRejected {
		t.Fatalf("expected REJECTED, got %s", res.Status)
	}

	if res.Reason != "duplicate accountId" {
		t.Fatalf("expected reason to be carried, got %q", res.Reason)
	}

	checked := flow.Health.Check(context.Background())

	status, details := checked.Status, checked.Details
	if status != health.StatusDOWN {
		t.Fatalf("expected registration health DOWN, got %s", status)
	}

	if details != "duplicate accountId" {
		t.Fatalf("expected details to carry the rejection reason, got %q", details)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowDoesNotCommitForeignMessagesAndCommitsOnlyOwn(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	otherStudentsResult := fakeReply("someone-elses-event-id", "acc-999", registration.StatusRegistered, "")
	ourResult := fakeReply(requestEventID, "acc-1", registration.StatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, otherStudentsResult, ourResult)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != registration.StatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowDoesNotCommitIrrelevantMessages(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	foreignAccountOurCausation := fakeReply(requestEventID, "acc-999", registration.StatusRegistered, "")
	ourAccountForeignCausation := fakeReply("someone-elses-event-id", "acc-1", registration.StatusRegistered, "")
	missingCausation := fakeReply("", "acc-1", registration.StatusRegistered, "")
	unknownStatus := fakeReply(requestEventID, "acc-1", registration.Status("PENDING"), "")
	ourResult := fakeReply(requestEventID, "acc-1", registration.StatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue,
		foreignAccountOurCausation,
		ourAccountForeignCausation,
		missingCausation,
		unknownStatus,
		ourResult,
	)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != registration.StatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowSkipsWithoutCommitAForeignMessagePickedUpDuringPriming(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	preExisting := fakeReply("unrelated-event-id", "acc-999", registration.StatusRegistered, "")
	consumer := &fakeSource{ready: true, primedReply: &preExisting}
	flow := baseFlow(producer, consumer)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	ourResult := fakeReply(requestEventID, "acc-1", registration.StatusRegistered, "")

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, ourResult)
	consumer.mu.Unlock()

	res := awaitOutcome(t, outcomeCh).result
	if res.Status != registration.StatusRegistered {
		t.Fatalf("expected REGISTERED from our own message, got %s", res.Status)
	}

	assertOnlyCommitted(t, consumer, ourResult)
}

func TestFlowRetriesOnTransientFetchErrorWithoutCrashing(t *testing.T) {
	t.Parallel()

	producer := &fakeProducer{}
	consumer := &fakeSource{ready: true, fetchErr: errors.New("broker unavailable")}
	flow := baseFlow(producer, consumer)
	flow.ReadinessTimeout = 50 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	outcomeCh := runFlow(ctx, flow)

	waitFor(t, func() bool { return producer.producedCount() >= 1 }, 2*time.Second)
	producer.mu.Lock()
	requestEventID := producer.produced[0].eventID
	producer.mu.Unlock()

	consumer.mu.Lock()
	consumer.queue = append(consumer.queue, fakeReply(requestEventID, "acc-1", registration.StatusRegistered, ""))
	consumer.mu.Unlock()

	got := awaitOutcome(t, outcomeCh)
	if got.result.Status != registration.StatusRegistered {
		t.Fatalf("expected eventual REGISTERED after transient error, got %s", got.result.Status)
	}
}
