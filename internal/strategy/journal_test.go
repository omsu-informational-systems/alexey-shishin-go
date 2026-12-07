package strategy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/market"
)

type fakeJournal struct {
	log       *callLog
	prior     Prior
	priorErr  error
	recordErr error
	markErr   error

	recorded     []Recommendation
	markedIDs    []string
	recordCtx    context.Context
	recordCtxErr error
	markCtx      context.Context
	markCtxErr   error
}

func (j *fakeJournal) Prior(context.Context, market.CandleClosed) (Prior, error) {
	j.log.add("Prior")

	return j.prior, j.priorErr
}

func (j *fakeJournal) Record(ctx context.Context, _ market.CandleClosed, recommendation Recommendation) error {
	j.log.add("Record")
	j.recordCtx = ctx
	j.recordCtxErr = ctx.Err()
	j.recorded = append(j.recorded, recommendation)

	return j.recordErr
}

func (j *fakeJournal) MarkPublished(ctx context.Context, sourceEventID string) error {
	j.log.add("MarkPublished")
	j.markCtx = ctx
	j.markCtxErr = ctx.Err()
	j.markedIDs = append(j.markedIDs, sourceEventID)

	return j.markErr
}

type countingStrategy struct {
	calls int
}

func (s *countingStrategy) Advance(market.Candle) Decision {
	s.calls++

	diagnostics, err := NewDiagnostics(map[string]any{"window": 3})
	if err != nil {
		panic(err)
	}

	d, err := NewHold(DataQualityOK, "r", "", diagnostics)
	if err != nil {
		panic(err)
	}

	return d
}

type journalFixture struct {
	handler  *Handler
	journal  *fakeJournal
	pub      *fakePublisher
	strategy *countingStrategy
	log      *callLog
	logs     *bytes.Buffer
}

func newJournalFixture() journalFixture {
	log := &callLog{}
	logs := &bytes.Buffer{}
	journal := &fakeJournal{log: log}
	pub := &fakePublisher{log: log}
	strategy := &countingStrategy{}
	handler := &Handler{
		Strategy:  strategy,
		Publisher: pub,
		Clock:     fixedClock(time.Date(2026, 1, 1, 0, 0, 5, 0, time.UTC)),
		Identity:  testIdentity(),
		Topic:     "t",
		Logger:    slog.New(slog.NewTextHandler(logs, nil)),
		Journal:   journal,
	}

	return journalFixture{handler: handler, journal: journal, pub: pub, strategy: strategy, log: log, logs: logs}
}

func assertCalls(t *testing.T, log *callLog, want ...string) {
	t.Helper()

	if !reflect.DeepEqual(log.calls, want) {
		t.Fatalf("expected call order %v, got %v", want, log.calls)
	}
}

func TestHandlerWithJournalRecordsBeforeProduceAndMarksAfter(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()

	if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertCalls(t, f.log, "Prior", "Record", "Publish", "MarkPublished")

	if len(f.journal.markedIDs) != 1 || f.journal.markedIDs[0] != cc.EventID() {
		t.Fatalf("expected MarkPublished for source event %q, got %v", cc.EventID(), f.journal.markedIDs)
	}

	if f.handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", f.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalKeepsSecretKeyOutOfRecordedEnvelope(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()

	if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	env, err := json.Marshal(envelopeOfRecommendationForTest("", f.journal.recorded[0]))
	if err != nil {
		t.Fatalf("marshal recorded recommendation: %v", err)
	}

	if strings.Contains(string(env), testIdentity().SecretKey()) {
		t.Fatalf("recorded recommendation leaked secretKey: %s", env)
	}
}

func TestHandlerWithJournalDoesNotProduceWhenRecordFails(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	failure := errors.New("disk full")
	f.journal.recordErr = failure

	err := f.handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the record error to propagate, got %v", err)
	}

	assertCalls(t, f.log, "Prior", "Record")

	if f.handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", f.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalSkipsProduceOnDuplicateRecord(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	f.journal.recordErr = ErrAlreadyRecorded

	if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected nil for a duplicate record, got %v", err)
	}

	assertCalls(t, f.log, "Prior", "Record")

	if !strings.Contains(f.logs.String(), "candle already processed") {
		t.Fatalf("expected already processed log, got %q", f.logs.String())
	}
}

func TestHandlerWithJournalDoesNotMarkWhenProduceFails(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	failure := errors.New("broker down")
	f.pub.err = failure

	err := f.handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the produce error to propagate, got %v", err)
	}

	assertCalls(t, f.log, "Prior", "Record", "Publish")

	if f.handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", f.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalWarnsAndReturnsNilWhenMarkFails(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	f.journal.markErr = errors.New("db gone")

	if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected nil when only MarkPublished fails, got %v", err)
	}

	assertCalls(t, f.log, "Prior", "Record", "Publish", "MarkPublished")

	if !strings.Contains(f.logs.String(), "level=WARN") || !strings.Contains(f.logs.String(), "publication mark failed") {
		t.Fatalf("expected a warn about the failed mark, got %q", f.logs.String())
	}

	if f.handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", f.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalSkipsAlreadyProcessedCandle(t *testing.T) {
	for name, status := range map[string]PriorStatus{"published": PriorPublished, "observed": PriorObserved} {
		t.Run(name, func(t *testing.T) {
			cc := loadCandleFixture(t)
			f := newJournalFixture()
			f.journal.prior = Prior{Status: status}

			if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			assertCalls(t, f.log, "Prior")

			if f.strategy.calls != 0 {
				t.Fatalf("expected no Decide for an already processed candle, got %d", f.strategy.calls)
			}

			if f.handler.PublishedRecommendations() != 0 {
				t.Fatalf("expected counter 0, got %d", f.handler.PublishedRecommendations())
			}

			out := f.logs.String()
			for _, field := range []string{"candle already processed", "eventId", "runId", "ticker", "sequenceNumber"} {
				if !strings.Contains(out, field) {
					t.Fatalf("expected log to contain %q, got %q", field, out)
				}
			}
		})
	}
}

func TestHandlerWithJournalRepublishesPendingRecommendationUnchanged(t *testing.T) {
	cc := loadCandleFixture(t)

	first := newJournalFixture()
	if err := first.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error on first delivery: %v", err)
	}

	second := newJournalFixture()
	second.handler.Clock = fixedClock(time.Date(2026, 1, 1, 0, 10, 0, 0, time.UTC))
	second.journal.prior = Prior{Status: PriorPending, Recommendation: first.journal.recorded[0]}

	if err := second.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error on redelivery: %v", err)
	}

	assertCalls(t, second.log, "Prior", "Publish", "MarkPublished")

	if second.strategy.calls != 0 {
		t.Fatalf("expected no Decide for a pending recommendation, got %d", second.strategy.calls)
	}

	if !reflect.DeepEqual(first.pub.lastRecommendation, second.pub.lastRecommendation) {
		t.Fatalf("expected the identical recommendation on republish\nwant: %+v\ngot:  %+v", first.pub.lastRecommendation, second.pub.lastRecommendation)
	}

	if second.pub.lastKey != cc.EventID() {
		t.Fatalf("expected key %q, got %q", cc.EventID(), second.pub.lastKey)
	}

	if second.handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1 after republish, got %d", second.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalPendingRepublishFailureKeepsCounterAndSkipsMark(t *testing.T) {
	cc := loadCandleFixture(t)

	first := newJournalFixture()
	if err := first.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	second := newJournalFixture()
	failure := errors.New("broker down")
	second.pub.err = failure
	second.journal.prior = Prior{Status: PriorPending, Recommendation: first.journal.recorded[0]}

	err := second.handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the produce error, got %v", err)
	}

	assertCalls(t, second.log, "Prior", "Publish")

	if second.handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", second.handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalPropagatesPriorError(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	failure := errors.New("lookup failed")
	f.journal.priorErr = failure

	err := f.handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the prior error to propagate, got %v", err)
	}

	assertCalls(t, f.log, "Prior")

	if f.strategy.calls != 0 {
		t.Fatalf("expected no Decide when Prior fails, got %d", f.strategy.calls)
	}
}

func TestHandlerWithJournalRunsPersistSegmentOutsideParentCancellation(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := f.handler.HandleCandle(ctx, cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	segments := map[string]struct {
		ctx    context.Context
		ctxErr error
	}{
		"Record":        {f.journal.recordCtx, f.journal.recordCtxErr},
		"Publish":       {f.pub.lastCtx, f.pub.ctxErr},
		"MarkPublished": {f.journal.markCtx, f.journal.markCtxErr},
	}
	for name, segment := range segments {
		if segment.ctxErr != nil {
			t.Fatalf("expected %s to run on a context detached from parent cancellation, got %v", name, segment.ctxErr)
		}

		if _, ok := segment.ctx.Deadline(); !ok {
			t.Fatalf("expected %s context to carry a timeout", name)
		}
	}
}

func TestHandlerWithJournalNeverLogsSecretKey(t *testing.T) {
	cc := loadCandleFixture(t)
	f := newJournalFixture()
	f.journal.markErr = errors.New("db gone")

	if err := f.handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(f.logs.String(), testIdentity().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", f.logs.String())
	}
}

func TestHandlerWithoutJournalKeepsParentContextForProduce(t *testing.T) {
	cc := loadCandleFixture(t)
	pub := &fakePublisher{}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}
	ctx := context.WithValue(context.Background(), struct{}{}, "marker")

	if err := h.HandleCandle(ctx, cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.lastCtx != ctx {
		t.Fatalf("expected the parent context to reach Produce unchanged when Journal is nil")
	}
}

func TestHandlerWithoutJournalOnlyProduces(t *testing.T) {
	cc := loadCandleFixture(t)
	log := &callLog{}
	pub := &fakePublisher{log: log}
	h := &Handler{Strategy: HoldStrategy{}, Publisher: pub, Identity: testIdentity(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertCalls(t, log, "Publish")

	if h.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", h.PublishedRecommendations())
	}
}

func TestNoJournalReportsNothingPriorAndAcceptsEveryWrite(t *testing.T) {
	cc := loadCandleFixture(t)

	var journal journalProtocol = noJournal{}

	prior, err := journal.Prior(context.Background(), cc)
	if err != nil || prior.Status != PriorNone {
		t.Fatalf("expected PriorNone without error, got %+v, %v", prior, err)
	}

	if err := journal.Record(context.Background(), cc, Recommendation{}); err != nil {
		t.Fatalf("expected Record to accept, got %v", err)
	}

	if err := journal.MarkPublished(context.Background(), cc.EventID()); err != nil {
		t.Fatalf("expected MarkPublished to accept, got %v", err)
	}
}

func TestNoJournalSegmentContextFollowsParent(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())

	segment, cancel := noJournal{}.segmentContext(parent)
	defer cancel()

	cancelParent()

	if segment.Err() == nil {
		t.Fatalf("expected the segment context to be cancelled with its parent")
	}

	if _, ok := segment.Deadline(); ok {
		t.Fatalf("expected no timeout on the segment context")
	}
}

func TestDurableJournalSegmentContextSurvivesParentCancellationWithTimeout(t *testing.T) {
	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()

	segment, cancel := durableJournal{}.segmentContext(parent)
	defer cancel()

	if segment.Err() != nil {
		t.Fatalf("expected the segment context detached from parent cancellation, got %v", segment.Err())
	}

	if _, ok := segment.Deadline(); !ok {
		t.Fatalf("expected the segment context to carry a timeout")
	}
}
