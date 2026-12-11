package market_test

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

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/market/internal/candleevents"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/events/eventstest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/health"
)

const (
	candleTopic      = "market.candle.closed"
	runTimeout       = 5 * time.Second
	candleEventType  = "market.candle.closed"
	expectedSuffix   = "candles"
	expectedReaderID = "candle-reader"
)

type fakeConsumer struct {
	mu      sync.Mutex
	queue   []broker.Message
	commits int
}

func (c *fakeConsumer) Fetch(ctx context.Context) (broker.Message, error) {
	c.mu.Lock()

	if len(c.queue) > 0 {
		msg := c.queue[0]
		c.queue = c.queue[1:]

		c.mu.Unlock()

		return msg, nil
	}

	c.mu.Unlock()

	<-ctx.Done()

	return broker.Message{}, ctx.Err()
}

func (c *fakeConsumer) Commit(context.Context, broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.commits++

	return nil
}

func (*fakeConsumer) Prime(context.Context) (broker.Message, bool) { return broker.Message{}, false }

func (*fakeConsumer) Ready() bool { return true }

func (*fakeConsumer) Close() error { return nil }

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

type handlerFunc func(ctx context.Context, cc market.CandleClosed) error

func (f handlerFunc) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	return f(ctx, cc)
}

func candleMessage(t *testing.T) broker.Message {
	t.Helper()

	payload := candleevents.CandleClosedPayload{
		RunID:          "run-1",
		Instrument:     candleevents.Instrument{Ticker: "SBER"},
		SequenceNumber: 7,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}
	env := eventstest.NewEnvelope(candleEventType, "corr-1", "platform", nil, payload)

	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal candle envelope: %v", err)
	}

	return broker.NewMessage(candleTopic, []byte("SBER"), raw)
}

func newModule(opener *fakeOpener, fatal *fatalRecorder, logs *bytes.Buffer) *market.Module {
	return market.New(market.Config{CandleTopic: candleTopic}, market.Deps{
		Logger: slog.New(slog.NewJSONHandler(logs, nil)),
		Opener: opener,
		Fatal:  fatal.record,
	})
}

func runAsync(ctx context.Context, module *market.Module, handlers ...market.CandleHandler) <-chan struct{} {
	done := make(chan struct{})

	go func() {
		defer close(done)

		module.Run(ctx, handlers...)
	}()

	return done
}

func awaitDone(t *testing.T, done <-chan struct{}) {
	t.Helper()

	select {
	case <-done:
	case <-time.After(runTimeout):
		t.Fatal("module run did not return in time")
	}
}

func TestRunOpensTheCandleConsumerWithTopicGroupSuffixAndFirstOffset(t *testing.T) {
	t.Parallel()

	opener := &fakeOpener{consumer: &fakeConsumer{}}
	module := newModule(opener, &fatalRecorder{}, &bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	done := runAsync(ctx, module)

	cancel()
	awaitDone(t, done)

	if len(opener.specs) != 1 {
		t.Fatalf("expected one consumer to be opened, got %d", len(opener.specs))
	}

	spec := opener.specs[0]

	if spec.Topic != candleTopic {
		t.Errorf("topic = %q, want %q", spec.Topic, candleTopic)
	}

	if spec.GroupSuffix != expectedSuffix {
		t.Errorf("group suffix = %q, want %q", spec.GroupSuffix, expectedSuffix)
	}

	if spec.StartOffset != broker.FirstOffset {
		t.Errorf("start offset = %v, want first offset", spec.StartOffset)
	}

	if spec.CommitInterval != 0 {
		t.Errorf("commit interval = %v, want the default", spec.CommitInterval)
	}

	checkers := module.HealthCheckers()
	if len(checkers) != 1 || spec.Liveness != broker.LivenessRecorder(checkers[0].(*broker.LivenessChecker)) {
		t.Errorf("the consumer must report liveness to the module health checker, got %#v", spec.Liveness)
	}
}

func TestHealthCheckersExposeTheCandleReader(t *testing.T) {
	t.Parallel()

	module := newModule(&fakeOpener{}, &fatalRecorder{}, &bytes.Buffer{})

	checkers := module.HealthCheckers()
	if len(checkers) != 1 || checkers[0].Name() != expectedReaderID {
		t.Fatalf("expected one %q checker, got %v", expectedReaderID, checkers)
	}

	if status := checkers[0].Check(context.Background()).Status; status != health.StatusUNKNOWN {
		t.Fatalf("a reader that has not fetched yet must be UNKNOWN, got %s", status)
	}
}

func TestRunFeedsStatsThenExternalHandlersThenTheLogHandler(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	opener := &fakeOpener{consumer: &fakeConsumer{queue: []broker.Message{candleMessage(t)}}}
	module := newModule(opener, &fatalRecorder{}, &logs)

	ctx, cancel := context.WithCancel(context.Background())

	var (
		processedWhenExternalRan int
		logSizeWhenExternalRan   int
	)

	external := handlerFunc(func(_ context.Context, _ market.CandleClosed) error {
		processedWhenExternalRan = module.Stats().ProcessedCandles()
		logSizeWhenExternalRan = strings.Count(logs.String(), "candle closed")

		cancel()

		return nil
	})

	awaitDone(t, runAsync(ctx, module, external))

	if processedWhenExternalRan != 1 {
		t.Errorf("stats must run before external handlers, processed = %d", processedWhenExternalRan)
	}

	if logSizeWhenExternalRan != 0 {
		t.Errorf("the log handler must run after external handlers, logged %d lines already", logSizeWhenExternalRan)
	}

	if got := strings.Count(logs.String(), "candle closed"); got != 1 {
		t.Errorf("the log handler must run once, logged %d lines", got)
	}

	if sequence := module.Stats().LastProcessedSequenceNumber(); sequence == nil || *sequence != 7 {
		t.Errorf("stats must observe sequence number 7, got %v", sequence)
	}
}

func TestRunReturnsQuietlyWhenTheBrokerClientIsClosed(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer

	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{err: broker.ErrClosed}, fatal, &logs)

	awaitDone(t, runAsync(context.Background(), module))

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a closed broker client is a clean shutdown, got fatal calls %v", calls)
	}

	if logs.Len() != 0 {
		t.Fatalf("a closed broker client must stay silent, got %s", logs.String())
	}
}

func TestRunReportsFatalWhenTheReaderSetupFails(t *testing.T) {
	t.Parallel()

	setupErr := errors.New("topic missing")
	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{err: setupErr}, fatal, &bytes.Buffer{})

	awaitDone(t, runAsync(context.Background(), module))

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "candle reader setup failed" || !errors.Is(calls[0].err, setupErr) {
		t.Fatalf("expected one fatal call about the reader setup, got %v", calls)
	}
}

func TestRunStaysSilentWhenTheReaderSetupFailsDuringShutdown(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{err: context.Canceled}, fatal, &bytes.Buffer{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	awaitDone(t, runAsync(ctx, module))

	if calls := fatal.snapshot(); len(calls) != 0 {
		t.Fatalf("a setup failure during shutdown must not be fatal, got %v", calls)
	}
}

func TestRunReportsFatalWhenNoConsumerIsReturned(t *testing.T) {
	t.Parallel()

	fatal := &fatalRecorder{}
	module := newModule(&fakeOpener{}, fatal, &bytes.Buffer{})

	awaitDone(t, runAsync(context.Background(), module))

	calls := fatal.snapshot()
	if len(calls) != 1 || calls[0].message != "candle source setup failed" {
		t.Fatalf("expected one fatal call about the source setup, got %v", calls)
	}
}
