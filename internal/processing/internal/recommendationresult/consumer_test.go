package recommendationresult_test

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/identity/accounttest"
	"github.com/omsu-informational-systems/alexey-shishin/internal/platform/clock"
	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/recommendationresult"
)

const awaitLimit = 5 * time.Second

type scriptedStep struct {
	delivery recommendationresult.Delivery
	err      error
}

type scriptedSource struct {
	mu      sync.Mutex
	steps   []scriptedStep
	drained chan struct{}
	once    sync.Once
}

func newScriptedSource(steps ...scriptedStep) *scriptedSource {
	return &scriptedSource{steps: steps, drained: make(chan struct{})}
}

func (s *scriptedSource) Fetch(ctx context.Context) (recommendationresult.Delivery, error) {
	s.mu.Lock()

	if len(s.steps) > 0 {
		step := s.steps[0]
		s.steps = s.steps[1:]

		s.mu.Unlock()

		return step.delivery, step.err
	}

	s.mu.Unlock()
	s.once.Do(func() { close(s.drained) })

	<-ctx.Done()

	return recommendationresult.Delivery{}, ctx.Err()
}

type commitCounter struct {
	mu    sync.Mutex
	count int
	err   error
}

func (c *commitCounter) commit(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.count++

	return c.err
}

func (c *commitCounter) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.count
}

type logRecord map[string]any

type recordingHandler struct {
	mu      sync.Mutex
	records []logRecord
}

func (*recordingHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordingHandler) Handle(_ context.Context, record slog.Record) error {
	line := logRecord{"level": record.Level.String(), "msg": record.Message}

	record.Attrs(func(attr slog.Attr) bool {
		line[attr.Key] = attr.Value.Any()

		return true
	})

	h.mu.Lock()
	defer h.mu.Unlock()

	h.records = append(h.records, line)

	return nil
}

func (h *recordingHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *recordingHandler) WithGroup(string) slog.Handler { return h }

func (h *recordingHandler) snapshot() []logRecord {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]logRecord(nil), h.records...)
}

type consumerRun struct {
	consumer *recommendationresult.Consumer
	source   *scriptedSource
	logs     *recordingHandler
	cancel   context.CancelFunc
	done     chan struct{}
}

func startConsumer(t *testing.T, fake *clock.Fake, steps ...scriptedStep) *consumerRun {
	t.Helper()

	logs := &recordingHandler{}
	source := newScriptedSource(steps...)
	consumer := &recommendationresult.Consumer{
		Source:   source,
		Identity: accounttest.Identity(),
		Logger:   slog.New(logs),
	}

	if fake != nil {
		consumer.Clock = fake
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		consumer.Run(ctx)
		close(done)
	}()

	return &consumerRun{consumer: consumer, source: source, logs: logs, cancel: cancel, done: done}
}

func (r *consumerRun) awaitDrained(t *testing.T) {
	t.Helper()

	select {
	case <-r.source.drained:
	case <-time.After(awaitLimit):
		t.Fatal("consumer did not consume the scripted deliveries")
	}
}

func (r *consumerRun) stop(t *testing.T) []logRecord {
	t.Helper()

	r.cancel()

	select {
	case <-r.done:
	case <-time.After(awaitLimit):
		t.Fatal("consumer did not stop after the context was cancelled")
	}

	return r.logs.snapshot()
}

func receivedStep(t *testing.T, mutate func(*recommendationresult.ResultSpec), counter *commitCounter) scriptedStep {
	t.Helper()

	spec := validSpec()
	if mutate != nil {
		mutate(&spec)
	}

	return scriptedStep{delivery: recommendationresult.NewReceivedDelivery(mustResult(t, spec), counter.commit)}
}

func TestConsumerLogsOwnAcceptedResultWithDiagnosticFieldsOnly(t *testing.T) {
	t.Parallel()

	commits := &commitCounter{}
	run := startConsumer(t, nil, receivedStep(t, nil, commits))
	run.awaitDrained(t)

	lines := run.stop(t)

	if len(lines) != 1 {
		t.Fatalf("expected exactly one log line, got %v", lines)
	}

	line := lines[0]
	if line["msg"] != "recommendation result received" || line["level"] != "INFO" {
		t.Fatalf("unexpected log line: %v", line)
	}

	wantKeys := []string{
		"accepted", "accountSignal", "causationId", "eventId", "executionQuantity", "executionSide",
		"executionStatus", "level", "msg", "notAccepted", "recommendationId", "recommendationStatus", "runId",
		"sequenceNumber", "sourceEventId", "statusReason", "ticker",
	}
	if got := sortedKeys(line); strings.Join(got, ",") != strings.Join(wantKeys, ",") {
		t.Fatalf("unexpected log keys:\n got: %v\nwant: %v", got, wantKeys)
	}

	assertLogValue(t, line, "eventId", "result-event-1")
	assertLogValue(t, line, "causationId", "recommendation-event-1")
	assertLogValue(t, line, "recommendationId", "recommendation-1")
	assertLogValue(t, line, "recommendationStatus", "ACCEPTED")
	assertLogValue(t, line, "executionStatus", "EXECUTED")
	assertLogValue(t, line, "executionSide", "BUY")
	assertLogValue(t, line, "executionQuantity", int64(10))
	assertLogValue(t, line, "accepted", int64(1))
	assertLogValue(t, line, "notAccepted", int64(0))

	if commits.total() != 1 {
		t.Fatalf("expected one commit, got %d", commits.total())
	}
}

func sortedKeys(line logRecord) []string {
	keys := make([]string, 0, len(line))
	for key := range line {
		keys = append(keys, key)
	}

	sort.Strings(keys)

	return keys
}

func assertLogValue(t *testing.T, line logRecord, key string, want any) {
	t.Helper()

	if line[key] != want {
		t.Fatalf("log field %s: expected %v, got %v", key, want, line[key])
	}
}

func TestConsumerOmitsExecutionFieldsWhenResultHasNoExecution(t *testing.T) {
	t.Parallel()

	commits := &commitCounter{}
	run := startConsumer(t, nil, receivedStep(t, func(s *recommendationresult.ResultSpec) { s.Execution = nil }, commits))
	run.awaitDrained(t)

	lines := run.stop(t)

	if len(lines) != 1 {
		t.Fatalf("expected one log line, got %v", lines)
	}

	for _, key := range []string{"executionStatus", "executionSide", "executionQuantity"} {
		if _, present := lines[0][key]; present {
			t.Fatalf("field %s must be absent without an execution: %v", key, lines[0])
		}
	}
}

func TestConsumerCountsAcceptedAndNotAcceptedSeparately(t *testing.T) {
	t.Parallel()

	commits := &commitCounter{}
	run := startConsumer(t, nil,
		receivedStep(t, nil, commits),
		receivedStep(t, func(s *recommendationresult.ResultSpec) { s.Status = "SOMETHING_NEW" }, commits),
		receivedStep(t, nil, commits),
	)
	run.awaitDrained(t)

	lines := run.stop(t)

	tally := run.consumer.Tally()
	if tally.Accepted != 2 || tally.NotAccepted != 1 {
		t.Fatalf("unexpected tally: %+v", tally)
	}

	if len(lines) != 3 {
		t.Fatalf("expected a log line per own result, got %d", len(lines))
	}

	assertLogValue(t, lines[2], "accepted", int64(2))
	assertLogValue(t, lines[2], "notAccepted", int64(1))

	if commits.total() != 3 {
		t.Fatalf("expected a commit per result, got %d", commits.total())
	}
}

func TestConsumerCommitsForeignResultsWithoutLogOrCount(t *testing.T) {
	t.Parallel()

	commits := &commitCounter{}
	run := startConsumer(t, nil,
		receivedStep(t, func(s *recommendationresult.ResultSpec) { s.AccountID = "other-account" }, commits),
		receivedStep(t, func(s *recommendationresult.ResultSpec) { s.StrategyID = "other-strategy" }, commits),
		receivedStep(t, func(s *recommendationresult.ResultSpec) {
			s.AccountID = "other-account"
			s.StrategyID = "other-strategy"
		}, commits),
	)
	run.awaitDrained(t)

	lines := run.stop(t)

	if len(lines) != 0 {
		t.Fatalf("foreign results must not be logged, got %v", lines)
	}

	if tally := run.consumer.Tally(); tally.Accepted != 0 || tally.NotAccepted != 0 || tally.Skipped != 0 {
		t.Fatalf("foreign results must not be counted: %+v", tally)
	}

	if commits.total() != 3 {
		t.Fatalf("expected every foreign result to be committed, got %d", commits.total())
	}
}

func TestConsumerCommitsSkippedDeliveriesWithoutLog(t *testing.T) {
	t.Parallel()

	commits := &commitCounter{}
	skipped := scriptedStep{delivery: recommendationresult.NewSkippedDelivery(commits.commit)}
	run := startConsumer(t, nil, skipped, skipped)
	run.awaitDrained(t)

	lines := run.stop(t)

	if len(lines) != 0 {
		t.Fatalf("skipped deliveries must not be logged, got %v", lines)
	}

	if commits.total() != 2 {
		t.Fatalf("expected both skipped deliveries to be committed, got %d", commits.total())
	}

	if tally := run.consumer.Tally(); tally.Skipped != 2 || tally.Accepted != 0 || tally.NotAccepted != 0 {
		t.Fatalf("expected two skipped and nothing else counted, got %+v", tally)
	}
}

type cancellingSource struct {
	cancel   context.CancelFunc
	delivery recommendationresult.Delivery
}

func (s *cancellingSource) Fetch(context.Context) (recommendationresult.Delivery, error) {
	s.cancel()

	return s.delivery, nil
}

func TestConsumerCommitsDeliveryWithLiveContextWhenStoppedMidDelivery(t *testing.T) {
	t.Parallel()

	var commitErr error

	commit := func(ctx context.Context) error {
		commitErr = ctx.Err()

		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	source := &cancellingSource{cancel: cancel, delivery: recommendationresult.NewSkippedDelivery(commit)}
	consumer := &recommendationresult.Consumer{
		Source:   source,
		Identity: accounttest.Identity(),
		Logger:   slog.New(&recordingHandler{}),
	}

	consumer.Run(ctx)

	if ctx.Err() == nil {
		t.Fatal("expected the run context to be cancelled")
	}

	if commitErr != nil {
		t.Fatalf("commit must not see the cancelled run context, got %v", commitErr)
	}

	if tally := consumer.Tally(); tally.Skipped != 1 {
		t.Fatalf("expected the delivery to be handled and counted, got %+v", tally)
	}
}

func TestConsumerKeepsReadingAfterCommitFailure(t *testing.T) {
	t.Parallel()

	failing := &commitCounter{err: errors.New("commit boom")}
	healthy := &commitCounter{}
	run := startConsumer(t, nil, receivedStep(t, nil, failing), receivedStep(t, nil, healthy))
	run.awaitDrained(t)

	lines := run.stop(t)

	if healthy.total() != 1 {
		t.Fatalf("expected the next delivery to be processed, got %d commits", healthy.total())
	}

	warnings := 0

	for _, line := range lines {
		if line["level"] == "WARN" && line["msg"] == "recommendation result commit failed" {
			warnings++
		}
	}

	if warnings != 1 {
		t.Fatalf("expected one commit warning, got %v", lines)
	}

	if tally := run.consumer.Tally(); tally.Accepted != 2 {
		t.Fatalf("expected both own results to be counted, got %+v", tally)
	}
}

func TestConsumerBacksOffOnFetchFailureAndRecovers(t *testing.T) {
	t.Parallel()

	fake := clock.NewFake(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	commits := &commitCounter{}
	run := startConsumer(t, fake,
		scriptedStep{err: errors.New("broker down")},
		scriptedStep{err: errors.New("broker still down")},
		receivedStep(t, nil, commits),
	)

	fake.BlockUntil(1)
	fake.Advance(time.Second)
	fake.BlockUntil(1)
	fake.Advance(time.Second)

	if fake.Waiters() != 1 {
		t.Fatalf("expected the second pause to be longer than the first, waiters=%d", fake.Waiters())
	}

	fake.Advance(time.Second)
	run.awaitDrained(t)

	lines := run.stop(t)

	if commits.total() != 1 {
		t.Fatalf("expected the delivery after recovery to be processed, got %d commits", commits.total())
	}

	warnings := 0

	for _, line := range lines {
		if line["level"] == "WARN" && line["msg"] == "recommendation result fetch failed, retrying" {
			warnings++
		}
	}

	if warnings != 2 {
		t.Fatalf("expected two fetch warnings, got %v", lines)
	}
}

func TestConsumerStopsSilentlyWhenContextIsCancelledWhileWaiting(t *testing.T) {
	t.Parallel()

	run := startConsumer(t, nil)
	run.awaitDrained(t)

	if lines := run.stop(t); len(lines) != 0 {
		t.Fatalf("a clean stop must not log, got %v", lines)
	}
}

func TestConsumerStopsDuringBackoffWithoutFurtherFetches(t *testing.T) {
	t.Parallel()

	fake := clock.NewFake(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	run := startConsumer(t, fake, scriptedStep{err: errors.New("broker down")})

	fake.BlockUntil(1)

	lines := run.stop(t)

	if len(lines) != 1 || lines[0]["msg"] != "recommendation result fetch failed, retrying" {
		t.Fatalf("expected only the fetch warning, got %v", lines)
	}
}
