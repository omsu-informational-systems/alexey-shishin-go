package candles_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/candles"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market/markettest"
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

func (h *recordingHandler) HandleCandle(context.Context, market.CandleClosed) error {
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

type fakeSource struct {
	log       *callLog
	mu        sync.Mutex
	queue     []candles.Delivery
	fetchErr  error
	commitErr error
	commits   int
}

func (s *fakeSource) Fetch(_ context.Context) (candles.Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.fetchErr != nil {
		err := s.fetchErr
		s.fetchErr = nil

		return candles.Delivery{}, err
	}

	if len(s.queue) == 0 {
		return candles.Delivery{}, errors.New("no more fake deliveries queued")
	}

	d := s.queue[0]
	s.queue = s.queue[1:]

	return d, nil
}

func (s *fakeSource) commit(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.commits++
	if s.log != nil {
		s.log.add("commit")
	}

	return s.commitErr
}

func (s *fakeSource) commitCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.commits
}

func candleMessage(t *testing.T, runID, ticker string, seq int64) market.CandleClosed {
	t.Helper()

	candle := markettest.Candle().WithRunID(runID).WithTicker(ticker).WithSequenceNumber(seq).Build()

	return market.NewCandleClosed("event-1", "corr-1", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), candle)
}

func decodeCandleClosed(t *testing.T, cc market.CandleClosed) market.CandleClosed {
	t.Helper()

	return cc
}

func decodedDelivery(t *testing.T, source *fakeSource, runID, ticker string, seq int64) candles.Delivery {
	t.Helper()

	return candles.NewDecodedDelivery(candleMessage(t, runID, ticker, seq), source.commit)
}

func skippedDelivery(source *fakeSource) candles.Delivery {
	return candles.NewSkippedDelivery(source.commit)
}

func failedDelivery(err error) candles.Delivery {
	return candles.NewFailedDelivery(err)
}

func TestHandleFeedsDecodedPayloadToHandlers(t *testing.T) {
	t.Parallel()

	var got market.Candle

	handler := &capturingHandler{capture: func(c market.Candle) { got = c }}
	source := &fakeSource{}
	c := candles.New(source, nil, handler)

	delivery := decodedDelivery(t, source, "run-1", "SBER", 1)

	if err := c.TestHandle(context.Background(), &delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got.RunID() != "run-1" || got.Instrument().Ticker != "SBER" || got.SequenceNumber() != 1 {
		t.Fatalf("unexpected candle %+v", got)
	}
}

type capturingHandler struct {
	capture func(market.Candle)
}

func (h *capturingHandler) HandleCandle(_ context.Context, cc market.CandleClosed) error {
	h.capture(cc.Candle())

	return nil
}

func TestHandleSkipsDeliveryCommitsAndDoesNotCallHandlers(t *testing.T) {
	t.Parallel()

	log := &callLog{}
	source := &fakeSource{log: log}
	c := candles.New(source, nil, &recordingHandler{name: "h", log: log})

	delivery := skippedDelivery(source)
	if err := c.TestHandle(context.Background(), &delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := log.snapshot(); len(got) != 1 || got[0] != "commit" {
		t.Fatalf("expected only a commit for a skipped delivery, got %v", got)
	}

	if source.commitCount() != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", source.commitCount())
	}
}

func TestHandleContinuesAfterSkippedDeliveryAndProcessesNextValidOne(t *testing.T) {
	t.Parallel()

	fs := &fakeSource{}
	fs.queue = append(fs.queue, skippedDelivery(fs), decodedDelivery(t, fs, "run-1", "SBER", 1))
	stats := candles.NewStats()
	c := candles.New(fs, nil, stats)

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

	if fs.commitCount() != 2 {
		t.Fatalf("expected 2 commits (skipped, valid processed), got %d", fs.commitCount())
	}
}

func TestHandleReturnsErrorWhenCommitOfSkippedDeliveryFails(t *testing.T) {
	t.Parallel()

	source := &fakeSource{commitErr: errors.New("commit failed")}
	c := candles.New(source, nil)

	delivery := skippedDelivery(source)
	if err := c.TestHandle(context.Background(), &delivery); err == nil {
		t.Fatalf("expected the commit failure to surface")
	}
}

func TestHandleDoesNotCommitOrCallHandlersOnFailedDelivery(t *testing.T) {
	t.Parallel()

	log := &callLog{}
	source := &fakeSource{log: log}
	c := candles.New(source, nil, &recordingHandler{name: "h", log: log})

	delivery := failedDelivery(errors.New("decode broke"))
	if err := c.TestHandle(context.Background(), &delivery); err == nil {
		t.Fatalf("expected a decode error")
	}

	if got := log.snapshot(); len(got) != 0 {
		t.Fatalf("expected no handler call and no commit, got %v", got)
	}
}

func TestHandleRunsAllHandlersInOrderBeforeCommit(t *testing.T) {
	t.Parallel()

	log := &callLog{}
	source := &fakeSource{log: log}
	c := candles.New(source, nil,
		&recordingHandler{name: "first", log: log},
		&recordingHandler{name: "second", log: log},
	)

	delivery := decodedDelivery(t, source, "run-1", "SBER", 5)
	if err := c.TestHandle(context.Background(), &delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{"first", "second", "commit"}
	if got := log.snapshot(); !equal(got, want) {
		t.Fatalf("expected call order %v, got %v", want, got)
	}
}

func TestHandleDoesNotCommitAndStopsWhenHandlerFails(t *testing.T) {
	t.Parallel()

	log := &callLog{}
	source := &fakeSource{log: log}
	c := candles.New(source, nil,
		&recordingHandler{name: "first", log: log},
		&recordingHandler{name: "failing", log: log, err: errors.New("boom")},
		&recordingHandler{name: "third", log: log},
	)

	delivery := decodedDelivery(t, source, "run-1", "SBER", 5)
	if err := c.TestHandle(context.Background(), &delivery); err == nil {
		t.Fatalf("expected the handler error to surface")
	}

	want := []string{"first", "failing"}
	if got := log.snapshot(); !equal(got, want) {
		t.Fatalf("expected %v and no commit, got %v", want, got)
	}
}

func TestHandleCommitsExactlyOnceWhenAllHandlersSucceed(t *testing.T) {
	t.Parallel()

	source := &fakeSource{}
	log := &callLog{}
	c := candles.New(source, nil, &recordingHandler{name: "a", log: log}, &recordingHandler{name: "b", log: log})

	delivery := decodedDelivery(t, source, "run-1", "SBER", 5)
	if err := c.TestHandle(context.Background(), &delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if source.commitCount() != 1 {
		t.Fatalf("expected exactly 1 commit, got %d", source.commitCount())
	}
}

func TestHandleWithoutHandlersStillCommitsCandle(t *testing.T) {
	t.Parallel()

	source := &fakeSource{}
	c := candles.New(source, nil)

	delivery := decodedDelivery(t, source, "run-1", "SBER", 5)
	if err := c.TestHandle(context.Background(), &delivery); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if source.commitCount() != 1 {
		t.Fatalf("expected 1 commit, got %d", source.commitCount())
	}
}

func TestRunRecoversFromTransientFetchErrorAndProcessesQueuedCandle(t *testing.T) {
	t.Parallel()

	fs := &fakeSource{fetchErr: errors.New("broker unavailable")}
	stats := candles.NewStats()
	c := candles.New(fs, nil, stats)

	fs.mu.Lock()
	fs.queue = append(fs.queue, decodedDelivery(t, fs, "run-1", "SBER", 1))
	fs.mu.Unlock()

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
