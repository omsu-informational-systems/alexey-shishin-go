package candles

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/broker"
	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
)

type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(call string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, call)
}

func (l *callLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

type recordingHandler struct {
	name string
	log  *callLog
	err  error
}

func (h *recordingHandler) HandleCandle(context.Context, events.Envelope, events.CandleClosedPayload) error {
	h.log.add(h.name)
	return h.err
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

type fakeConsumer struct {
	log        *callLog
	mu         sync.Mutex
	queue      []broker.Message
	fetchErr   error
	commits    []broker.Message
	commitErr  error
	readyValue bool
}

func (c *fakeConsumer) Fetch(ctx context.Context) (broker.Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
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

func (c *fakeConsumer) Commit(ctx context.Context, msg broker.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.commits = append(c.commits, msg)
	if c.log != nil {
		c.log.add("commit")
	}
	return c.commitErr
}

func (c *fakeConsumer) Prime(ctx context.Context) (broker.Message, bool) {
	return broker.Message{}, false
}

func (c *fakeConsumer) Ready() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.readyValue
}

func (c *fakeConsumer) Close() error { return nil }

func candleMessage(t *testing.T, runID, ticker string, seq int64) broker.Message {
	t.Helper()
	payload := events.CandleClosedPayload{
		RunID:          runID,
		Instrument:     events.Instrument{Ticker: ticker},
		SequenceNumber: seq,
		CandleTime:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		Open:           "100.50",
		High:           "101.00",
		Low:            "99.90",
		Close:          "100.80",
		Volume:         1000,
	}
	env := events.NewEnvelope("market.candle.closed", "corr-1", "platform", nil, payload)
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return broker.Message{Topic: "market.candle.closed", Value: raw}
}

func TestHandleFeedsDecodedPayloadToHandlers(t *testing.T) {
	var got events.CandleClosedPayload
	handler := &capturingHandler{capture: func(p events.CandleClosedPayload) { got = p }}
	c := New(&fakeConsumer{}, nil, handler)

	if err := c.handle(context.Background(), candleMessage(t, "run-1", "SBER", 1)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.RunID != "run-1" || got.Instrument.Ticker != "SBER" || got.SequenceNumber != 1 {
		t.Fatalf("unexpected payload %+v", got)
	}
	if got.Open != "100.50" || got.Close != "100.80" {
		t.Fatalf("expected decimal fields kept as strings, got open=%q close=%q", got.Open, got.Close)
	}
}

type capturingHandler struct {
	capture func(events.CandleClosedPayload)
}

func (h *capturingHandler) HandleCandle(_ context.Context, _ events.Envelope, p events.CandleClosedPayload) error {
	h.capture(p)
	return nil
}

func invalidCandleMessage(t *testing.T) broker.Message {
	t.Helper()
	payload := events.CandleClosedPayload{
		RunID:      "",
		Instrument: events.Instrument{Ticker: "SBER"},
		Open:       "100.50",
		High:       "101.00",
		Low:        "99.90",
		Close:      "100.80",
	}
	env := events.NewEnvelope(eventTypeCandleClosed, "corr-1", "platform", nil, payload)
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	return broker.Message{Topic: "market.candle.closed", Value: raw}
}

func TestHandleSkipsInvalidCandleCommitsAndDoesNotCallHandlers(t *testing.T) {
	log := &callLog{}
	fc := &fakeConsumer{log: log}
	c := New(fc, nil, &recordingHandler{name: "h", log: log})

	if err := c.handle(context.Background(), invalidCandleMessage(t)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := log.snapshot(); len(got) != 1 || got[0] != "commit" {
		t.Fatalf("expected only a commit for an invalid candle, got %v", got)
	}
	if len(fc.commits) != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", len(fc.commits))
	}
}

func TestHandleSkipsCandleWithInvalidEnvelopeCommitsAndDoesNotCallHandlers(t *testing.T) {
	cases := map[string]string{
		"missing correlationId": `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","producer":"platform","payload":{"runId":"run-1"}}`,
		"missing producer":      `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","payload":{"runId":"run-1"}}`,
		"missing schemaVersion": `{"eventId":"e1","eventType":"market.candle.closed","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":{"runId":"run-1"}}`,
		"missing eventId":       `{"eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":{"runId":"run-1"}}`,
		"null payload":          `{"eventId":"e1","eventType":"market.candle.closed","schemaVersion":"1.0","occurredAt":"2026-01-01T00:00:00Z","correlationId":"corr-1","producer":"platform","payload":null}`,
	}

	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			log := &callLog{}
			fc := &fakeConsumer{log: log}
			c := New(fc, nil, &recordingHandler{name: "h", log: log})

			if err := c.handle(context.Background(), broker.Message{Value: []byte(raw)}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got := log.snapshot(); len(got) != 1 || got[0] != "commit" {
				t.Fatalf("expected only a commit for %s, got %v", name, got)
			}
		})
	}
}

func TestHandleContinuesAfterInvalidCandleAndProcessesNextValidOne(t *testing.T) {
	fc := &fakeConsumer{}
	fc.queue = append(fc.queue, invalidCandleMessage(t), candleMessage(t, "run-1", "SBER", 1))
	stats := NewStats()
	c := New(fc, nil, stats)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()

	waitFor(t, func() bool { return stats.ProcessedCandles() == 1 }, 3*time.Second)

	cancel()
	<-done

	if len(fc.commits) != 2 {
		t.Fatalf("expected 2 commits (invalid skipped, valid processed), got %d", len(fc.commits))
	}
}

func TestHandleSkipsCommitsAndDoesNotCallHandlersForOtherEventTypes(t *testing.T) {
	log := &callLog{}
	fc := &fakeConsumer{log: log}
	c := New(fc, nil, &recordingHandler{name: "h", log: log})

	foreign := events.NewEnvelope("market.candle.opened", "corr-1", "platform", nil, events.CandleClosedPayload{RunID: "run-1"})
	raw, err := json.Marshal(foreign)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}

	if err := c.handle(context.Background(), broker.Message{Topic: "market.candle.closed", Value: raw}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := log.snapshot(); len(got) != 1 || got[0] != "commit" {
		t.Fatalf("expected only a commit for a foreign event, got %v", got)
	}
}

func TestHandleReturnsErrorWhenCommitOfSkippedEventFails(t *testing.T) {
	c := New(&fakeConsumer{commitErr: errors.New("commit failed")}, nil)

	raw, err := json.Marshal(events.NewEnvelope("something.else", "corr-1", "platform", nil, map[string]string{}))
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}

	if err := c.handle(context.Background(), broker.Message{Value: raw}); err == nil {
		t.Fatalf("expected the commit failure to surface")
	}
}

func TestHandleDoesNotCommitOrCallHandlersOnDecodeFailure(t *testing.T) {
	log := &callLog{}
	c := New(&fakeConsumer{log: log}, nil, &recordingHandler{name: "h", log: log})

	if err := c.handle(context.Background(), broker.Message{Value: []byte("not-json")}); err == nil {
		t.Fatalf("expected a decode error")
	}

	if got := log.snapshot(); len(got) != 0 {
		t.Fatalf("expected no handler call and no commit, got %v", got)
	}
}

func TestHandleRunsAllHandlersInOrderBeforeCommit(t *testing.T) {
	log := &callLog{}
	c := New(&fakeConsumer{log: log}, nil,
		&recordingHandler{name: "first", log: log},
		&recordingHandler{name: "second", log: log},
	)

	if err := c.handle(context.Background(), candleMessage(t, "run-1", "SBER", 5)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{"first", "second", "commit"}
	if got := log.snapshot(); !equal(got, want) {
		t.Fatalf("expected call order %v, got %v", want, got)
	}
}

func TestHandleDoesNotCommitAndStopsWhenHandlerFails(t *testing.T) {
	log := &callLog{}
	c := New(&fakeConsumer{log: log}, nil,
		&recordingHandler{name: "first", log: log},
		&recordingHandler{name: "failing", log: log, err: errors.New("boom")},
		&recordingHandler{name: "third", log: log},
	)

	if err := c.handle(context.Background(), candleMessage(t, "run-1", "SBER", 5)); err == nil {
		t.Fatalf("expected the handler error to surface")
	}

	want := []string{"first", "failing"}
	if got := log.snapshot(); !equal(got, want) {
		t.Fatalf("expected %v and no commit, got %v", want, got)
	}
}

func TestHandleCommitsExactlyOnceWhenAllHandlersSucceed(t *testing.T) {
	fc := &fakeConsumer{}
	log := &callLog{}
	c := New(fc, nil, &recordingHandler{name: "a", log: log}, &recordingHandler{name: "b", log: log})

	if err := c.handle(context.Background(), candleMessage(t, "run-1", "SBER", 5)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(fc.commits) != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", len(fc.commits))
	}
}

func TestHandleWithoutHandlersStillCommitsCandle(t *testing.T) {
	fc := &fakeConsumer{}
	c := New(fc, nil)

	if err := c.handle(context.Background(), candleMessage(t, "run-1", "SBER", 5)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(fc.commits) != 1 {
		t.Fatalf("expected 1 commit, got %d", len(fc.commits))
	}
}

func TestRunRecoversFromTransientFetchErrorAndProcessesQueuedCandle(t *testing.T) {
	fc := &fakeConsumer{fetchErr: errors.New("broker unavailable")}
	stats := NewStats()
	c := New(fc, nil, stats)

	fc.mu.Lock()
	fc.queue = append(fc.queue, candleMessage(t, "run-1", "SBER", 1))
	fc.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()

	waitFor(t, func() bool { return stats.ProcessedCandles() == 1 }, 3*time.Second)

	cancel()
	<-done
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func decodePayload(t *testing.T, msg broker.Message) events.CandleClosedPayload {
	t.Helper()
	var env events.Envelope
	if err := json.Unmarshal(msg.Value, &env); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	var payload events.CandleClosedPayload
	if err := env.DecodePayload(&payload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	return payload
}

func payloadEnvelope(t *testing.T) events.Envelope {
	t.Helper()
	return events.NewEnvelope("market.candle.closed", "corr-1", "platform", nil, struct{}{})
}
