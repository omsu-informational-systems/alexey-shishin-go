package identity_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/heartbeatevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/internal/registrationevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/ids"
)

const (
	requestTopic  = "account.registration.request"
	resultTopic   = "account.registration.result"
	heartbeatName = "account.service.heartbeat"
	awaitTimeout  = 10 * time.Second
)

type fakeConsumer struct {
	mu      sync.Mutex
	replies chan broker.Message
	closes  int
}

func (c *fakeConsumer) Fetch(ctx context.Context) (broker.Message, error) {
	select {
	case msg := <-c.replies:
		return msg, nil
	case <-ctx.Done():
		return broker.Message{}, ctx.Err()
	}
}

func (*fakeConsumer) Commit(context.Context, broker.Message) error { return nil }

func (*fakeConsumer) Prime(context.Context) (broker.Message, bool) { return broker.Message{}, false }

func (*fakeConsumer) Ready() bool { return true }

func (c *fakeConsumer) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closes++

	return nil
}

func (c *fakeConsumer) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.closes
}

type fakeOpener struct {
	mu       sync.Mutex
	specs    []broker.ConsumerSpec
	consumer broker.Consumer
	err      error
}

func (o *fakeOpener) OpenConsumer(_ context.Context, spec broker.ConsumerSpec) (broker.Consumer, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.specs = append(o.specs, spec)

	return o.consumer, o.err
}

type published struct {
	topic string
	key   string
	event events.Envelope
}

type recordingPublisher struct {
	out chan published
}

func newRecordingPublisher() *recordingPublisher {
	return &recordingPublisher{out: make(chan published, 16)}
}

func (p *recordingPublisher) Produce(_ context.Context, topic, key string, event events.Envelope) error {
	p.out <- published{topic: topic, key: key, event: event}

	return nil
}

type fatalCall struct {
	message string
	err     error
}

type fatalRecorder struct {
	mu    sync.Mutex
	calls []fatalCall
}

func (r *fatalRecorder) record(message string, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.calls = append(r.calls, fatalCall{message: message, err: err})
}

func (r *fatalRecorder) snapshot() []fatalCall {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]fatalCall(nil), r.calls...)
}

type sequenceIDs struct {
	mu   sync.Mutex
	next int
}

func (s *sequenceIDs) NewID() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.next++

	return "id-" + string(rune('a'+s.next-1))
}

func testConfig() identity.Config {
	return identity.Config{
		RegistrationRequestTopic: requestTopic,
		RegistrationResultTopic:  resultTopic,
		HeartbeatTopic:           heartbeatName,
		HeartbeatInterval:        5 * time.Millisecond,
		AppVersion:               "1.2.3",
	}
}

func newModule(opener *fakeOpener, publisher broker.EnvelopePublisher, fatal *fatalRecorder) *identity.Module {
	return identity.New(testConfig(), identity.Deps{
		Logger:    slog.New(slog.DiscardHandler),
		Opener:    opener,
		Publisher: publisher,
		Clock:     clock.System(),
		IDs:       ids.SystemSource{},
		Fatal:     fatal.record,
	})
}

func TestHealthCheckersAreRegistrationThenRegistrationReader(t *testing.T) {
	t.Parallel()

	module := newModule(&fakeOpener{}, newRecordingPublisher(), &fatalRecorder{})

	checkers := module.HealthCheckers()
	if len(checkers) != 2 || checkers[0].Name() != "registration" || checkers[1].Name() != "registration-reader" {
		t.Fatalf("expected registration then registration-reader, got %v", checkers)
	}

	for _, checker := range checkers {
		if status := checker.Check(context.Background()).Status; status != health.StatusUNKNOWN {
			t.Errorf("%s must start UNKNOWN, got %s", checker.Name(), status)
		}
	}
}

func TestRegisterOpensTheResultConsumerWithTopicGroupSuffixAndFirstOffset(t *testing.T) {
	t.Parallel()

	opener := &fakeOpener{err: broker.ErrClosed}
	fatal := &fatalRecorder{}
	module := newModule(opener, newRecordingPublisher(), fatal)

	_, err := module.Register(context.Background(), accounttest.Identity())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("a closed broker client must surface as context.Canceled, got %v", err)
	}

	if len(opener.specs) != 1 {
		t.Fatalf("expected one consumer to be opened, got %d", len(opener.specs))
	}

	spec := opener.specs[0]
	if spec.Topic != resultTopic || spec.GroupSuffix != "registration" || spec.StartOffset != broker.FirstOffset {
		t.Errorf("unexpected consumer spec %+v", spec)
	}

	if spec.CommitInterval != 0 {
		t.Errorf("commit interval = %v, want the default", spec.CommitInterval)
	}

	readerChecker := module.HealthCheckers()[1]
	if recorder, ok := readerChecker.(broker.LivenessRecorder); !ok || spec.Liveness != recorder {
		t.Errorf("the consumer must report to the registration-reader checker, got %#v", spec.Liveness)
	}

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Errorf("a closed broker client is not fatal, got %v", calls)
	}
}

func TestRegisterReportsFatalWhenTheReaderSetupFails(t *testing.T) {
	t.Parallel()

	setupErr := errors.New("topic missing")
	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{err: setupErr}, newRecordingPublisher(), fatal)

	_, err := module.Register(context.Background(), accounttest.Identity())
	if !errors.Is(err, setupErr) {
		t.Fatalf("expected the setup error, got %v", err)
	}

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "registration result reader setup failed" || !errors.Is(calls[0].err, setupErr) {
		t.Fatalf("expected one fatal call about the reader setup, got %v", calls)
	}
}

func TestRegisterStaysSilentWhenTheReaderSetupFailsDuringShutdown(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{err: context.Canceled}, newRecordingPublisher(), fatal)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, err := module.Register(ctx, accounttest.Identity()); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a setup failure during shutdown must not be fatal, got %v", calls)
	}
}

func TestRegisterReportsFatalWhenThePublisherIsMissing(t *testing.T) {
	t.Parallel()

	consumer := &fakeConsumer{replies: make(chan broker.Message)}
	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{consumer: consumer}, nil, fatal)

	if _, err := module.Register(context.Background(), accounttest.Identity()); err == nil {
		t.Fatal("expected an error without a publisher")
	}

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "registration publisher setup failed" {
		t.Fatalf("expected one fatal call about the publisher setup, got %v", calls)
	}

	if consumer.closeCount() != 1 {
		t.Fatalf("the consumer must be closed once, got %d", consumer.closeCount())
	}
}

func resultMessage(t *testing.T, accountID, causationID string, status registrationevents.RegistrationStatus) broker.Message {
	t.Helper()

	payload := registrationevents.RegistrationResultPayload{AccountID: accountID, Status: status}
	env := eventstest.NewEnvelope("account.registration.result", "corr-1", "platform", &causationID, payload)

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal result envelope: %v", err)
	}

	return broker.NewMessage(resultTopic, []byte(accountID), raw)
}

func TestRegisterPublishesTheRequestAndReturnsTheRegisteredResult(t *testing.T) {
	t.Parallel()

	consumer := &fakeConsumer{replies: make(chan broker.Message, 1)}
	publisher := newRecordingPublisher()
	module := newModule(&fakeOpener{consumer: consumer}, publisher, &fatalRecorder{})
	account := accounttest.Identity()

	resultCh := make(chan identity.RegistrationResult, 1)
	errCh := make(chan error, 1)

	go func() {
		result, err := module.Register(context.Background(), accounttest.Identity())
		resultCh <- result

		errCh <- err
	}()

	var request published

	select {
	case request = <-publisher.out:
	case <-time.After(awaitTimeout):
		t.Fatal("the registration request was not published")
	}

	consumer.replies <- resultMessage(t, account.AccountID(), request.event.EventID, registrationevents.RegistrationStatusRegistered)

	select {
	case result := <-resultCh:
		if result.Status != identity.StatusRegistered {
			t.Fatalf("expected a registered result, got %+v", result)
		}
	case <-time.After(awaitTimeout):
		t.Fatal("registration did not finish")
	}

	if err := <-errCh; err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if request.topic != requestTopic || request.key != account.AccountID() {
		t.Errorf("request published to %q with key %q", request.topic, request.key)
	}

	if status := module.HealthCheckers()[0].Check(context.Background()).Status; status != health.StatusUP {
		t.Errorf("the registration checker must be UP after registering, got %s", status)
	}

	if consumer.closeCount() != 1 {
		t.Errorf("the result consumer must be closed after the flow, got %d closes", consumer.closeCount())
	}
}

type candleCounters struct{}

func (candleCounters) ProcessedCandles() int { return 11 }

func (candleCounters) LastProcessedSequenceNumber() *int {
	sequence := 42

	return &sequence
}

type recommendationCounter struct{}

func (recommendationCounter) PublishedRecommendations() int { return 5 }

func TestHeartbeatPublishesIdentityCountersAndVersion(t *testing.T) {
	t.Parallel()

	publisher := newRecordingPublisher()
	started := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	module := identity.New(testConfig(), identity.Deps{
		Logger:    slog.New(slog.DiscardHandler),
		Opener:    &fakeOpener{},
		Publisher: publisher,
		Clock:     clock.NewFake(started),
		IDs:       &sequenceIDs{},
		Fatal:     (&fatalRecorder{}).record,
	})

	runner := module.Heartbeat(accounttest.Identity(), identity.HeartbeatCounters{
		Candles:         candleCounters{},
		Recommendations: recommendationCounter{},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go runner.Run(ctx)

	var beat published

	select {
	case beat = <-publisher.out:
	case <-time.After(awaitTimeout):
		t.Fatal("no heartbeat was published")
	}

	payload, ok := beat.event.Payload.(heartbeatevents.HeartbeatPayload)
	if !ok {
		t.Fatalf("unexpected heartbeat payload %T", beat.event.Payload)
	}

	account := accounttest.Identity()

	if beat.topic != heartbeatName || beat.key != account.AccountID() || beat.event.EventType != heartbeatName {
		t.Errorf("heartbeat published to %q with key %q as %q", beat.topic, beat.key, beat.event.EventType)
	}

	if payload.AccountID != account.AccountID() || payload.SecretKey != account.SecretKey() || payload.ServiceName != account.ServiceName() {
		t.Errorf("heartbeat must carry the registered identity, got %+v", payload)
	}

	if payload.InstanceID != "id-a" || !payload.StartedAt.Equal(started) {
		t.Errorf("instance %q started %v, want id-a started %v", payload.InstanceID, payload.StartedAt, started)
	}

	if payload.ProcessedCandles != 11 || payload.PublishedRecommendations != 5 ||
		payload.LastProcessedSequenceNumber == nil || *payload.LastProcessedSequenceNumber != 42 {
		t.Errorf("heartbeat counters were not forwarded: %+v", payload)
	}

	if payload.Metadata["appVersion"] != "1.2.3" {
		t.Errorf("heartbeat metadata = %v, want the app version", payload.Metadata)
	}
}
