package strategy_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

func assertCalls(t *testing.T, log *strategy.CallLogForTest, want ...string) {
	t.Helper()

	if !reflect.DeepEqual(log.Calls(), want) {
		t.Fatalf("expected call order %v, got %v", want, log.Calls())
	}
}

func TestHandlerWithJournalRecordsBeforeProduceAndMarksAfter(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()

	if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertCalls(t, f.Log, "Prior", "Record", "Publish", "MarkPublished")

	if len(f.Journal.MarkedIDs) != 1 || f.Journal.MarkedIDs[0] != cc.EventID() {
		t.Fatalf("expected MarkPublished for source event %q, got %v", cc.EventID(), f.Journal.MarkedIDs)
	}

	if f.Handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", f.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalKeepsSecretKeyOutOfRecordedEnvelope(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()

	if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	env, err := json.Marshal(strategy.EnvelopeOfRecommendationForTest("", f.Journal.Recorded[0]))
	if err != nil {
		t.Fatalf("marshal recorded recommendation: %v", err)
	}

	if strings.Contains(string(env), strategy.TestIdentityForTest().SecretKey()) {
		t.Fatalf("recorded recommendation leaked secretKey: %s", env)
	}
}

func TestHandlerWithJournalDoesNotProduceWhenRecordFails(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	failure := errors.New("disk full")
	f.Journal.RecordErr = failure

	err := f.Handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the record error to propagate, got %v", err)
	}

	assertCalls(t, f.Log, "Prior", "Record")

	if f.Handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", f.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalSkipsProduceOnDuplicateRecord(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	f.Journal.RecordErr = strategy.ErrAlreadyRecorded

	if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected nil for a duplicate record, got %v", err)
	}

	assertCalls(t, f.Log, "Prior", "Record")

	if !strings.Contains(f.Logs.String(), "candle already processed") {
		t.Fatalf("expected already processed log, got %q", f.Logs.String())
	}
}

func TestHandlerWithJournalDoesNotMarkWhenProduceFails(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	failure := errors.New("broker down")
	f.Pub.Err = failure

	err := f.Handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the produce error to propagate, got %v", err)
	}

	assertCalls(t, f.Log, "Prior", "Record", "Publish")

	if f.Handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", f.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalWarnsAndReturnsNilWhenMarkFails(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	f.Journal.MarkErr = errors.New("db gone")

	if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("expected nil when only MarkPublished fails, got %v", err)
	}

	assertCalls(t, f.Log, "Prior", "Record", "Publish", "MarkPublished")

	if !strings.Contains(f.Logs.String(), "level=WARN") || !strings.Contains(f.Logs.String(), "publication mark failed") {
		t.Fatalf("expected a warn about the failed mark, got %q", f.Logs.String())
	}

	if f.Handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", f.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalSkipsAlreadyProcessedCandle(t *testing.T) {
	t.Parallel()

	cases := map[string]strategy.PriorStatus{"published": strategy.PriorPublished, "observed": strategy.PriorObserved}
	for name, status := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cc := strategy.LoadCandleFixtureForTest(t)
			f := strategy.NewJournalFixtureForTest()
			f.Journal.PriorResult = strategy.Prior{Status: status}

			if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			assertCalls(t, f.Log, "Prior")

			if f.Strategy.Calls != 0 {
				t.Fatalf("expected no Decide for an already processed candle, got %d", f.Strategy.Calls)
			}

			if f.Handler.PublishedRecommendations() != 0 {
				t.Fatalf("expected counter 0, got %d", f.Handler.PublishedRecommendations())
			}

			out := f.Logs.String()
			for _, field := range []string{"candle already processed", "eventId", "runId", "ticker", "sequenceNumber"} {
				if !strings.Contains(out, field) {
					t.Fatalf("expected log to contain %q, got %q", field, out)
				}
			}
		})
	}
}

func TestHandlerWithJournalRepublishesPendingRecommendationUnchanged(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	first := strategy.NewJournalFixtureForTest()
	if err := first.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error on first delivery: %v", err)
	}

	second := strategy.NewJournalFixtureForTest()
	second.Handler.Clock = strategy.FixedClockForTest(time.Date(2026, 1, 1, 0, 10, 0, 0, time.UTC))
	second.Journal.PriorResult = strategy.Prior{Status: strategy.PriorPending, Recommendation: first.Journal.Recorded[0]}

	if err := second.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error on redelivery: %v", err)
	}

	assertCalls(t, second.Log, "Prior", "Publish", "MarkPublished")

	if second.Strategy.Calls != 0 {
		t.Fatalf("expected no Decide for a pending recommendation, got %d", second.Strategy.Calls)
	}

	if !reflect.DeepEqual(first.Pub.LastRecommendation, second.Pub.LastRecommendation) {
		t.Fatalf("expected the identical recommendation on republish\nwant: %+v\ngot:  %+v", first.Pub.LastRecommendation, second.Pub.LastRecommendation)
	}

	if second.Pub.LastKey != cc.EventID() {
		t.Fatalf("expected key %q, got %q", cc.EventID(), second.Pub.LastKey)
	}

	if second.Handler.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1 after republish, got %d", second.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalPendingRepublishFailureKeepsCounterAndSkipsMark(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	first := strategy.NewJournalFixtureForTest()
	if err := first.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	second := strategy.NewJournalFixtureForTest()
	failure := errors.New("broker down")
	second.Pub.Err = failure
	second.Journal.PriorResult = strategy.Prior{Status: strategy.PriorPending, Recommendation: first.Journal.Recorded[0]}

	err := second.Handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the produce error, got %v", err)
	}

	assertCalls(t, second.Log, "Prior", "Publish")

	if second.Handler.PublishedRecommendations() != 0 {
		t.Fatalf("expected counter 0, got %d", second.Handler.PublishedRecommendations())
	}
}

func TestHandlerWithJournalPropagatesPriorError(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	failure := errors.New("lookup failed")
	f.Journal.PriorErr = failure

	err := f.Handler.HandleCandle(context.Background(), cc)

	if !errors.Is(err, failure) {
		t.Fatalf("expected the prior error to propagate, got %v", err)
	}

	assertCalls(t, f.Log, "Prior")

	if f.Strategy.Calls != 0 {
		t.Fatalf("expected no Decide when Prior fails, got %d", f.Strategy.Calls)
	}
}

func TestHandlerWithJournalRunsPersistSegmentOutsideParentCancellation(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := f.Handler.HandleCandle(ctx, cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	segments := map[string]struct {
		ctx    context.Context
		ctxErr error
	}{
		"Record":        {f.Journal.RecordCtx, f.Journal.RecordCtxErr},
		"Publish":       {f.Pub.LastCtx, f.Pub.CtxErr},
		"MarkPublished": {f.Journal.MarkCtx, f.Journal.MarkCtxErr},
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
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	f := strategy.NewJournalFixtureForTest()
	f.Journal.MarkErr = errors.New("db gone")

	if err := f.Handler.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if strings.Contains(f.Logs.String(), strategy.TestIdentityForTest().SecretKey()) {
		t.Fatalf("log output leaked secretKey: %s", f.Logs.String())
	}
}

type parentContextMarkerKey struct{}

func TestHandlerWithoutJournalKeepsParentContextForProduce(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	pub := &strategy.FakePublisherForTest{}
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}
	ctx := context.WithValue(context.Background(), parentContextMarkerKey{}, "marker")

	if err := h.HandleCandle(ctx, cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if pub.LastCtx != ctx {
		t.Fatalf("expected the parent context to reach Produce unchanged when Journal is nil")
	}
}

func TestHandlerWithoutJournalOnlyProduces(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)
	log := &strategy.CallLogForTest{}
	pub := &strategy.FakePublisherForTest{Log: log}
	h := &strategy.Handler{Strategy: strategy.HoldStrategy{}, Publisher: pub, Identity: strategy.TestIdentityForTest(), Topic: "t"}

	if err := h.HandleCandle(context.Background(), cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertCalls(t, log, "Publish")

	if h.PublishedRecommendations() != 1 {
		t.Fatalf("expected counter 1, got %d", h.PublishedRecommendations())
	}
}

func TestNoJournalReportsNothingPriorAndAcceptsEveryWrite(t *testing.T) {
	t.Parallel()

	cc := strategy.LoadCandleFixtureForTest(t)

	prior, err := strategy.NoJournalPriorForTest(context.Background(), cc)
	if err != nil || prior.Status != strategy.PriorNone {
		t.Fatalf("expected PriorNone without error, got %+v, %v", prior, err)
	}

	if err := strategy.NoJournalRecordForTest(context.Background(), cc, strategy.Recommendation{}); err != nil {
		t.Fatalf("expected Record to accept, got %v", err)
	}

	if err := strategy.NoJournalMarkPublishedForTest(context.Background(), cc.EventID()); err != nil {
		t.Fatalf("expected MarkPublished to accept, got %v", err)
	}
}

func TestNoJournalSegmentContextFollowsParent(t *testing.T) {
	t.Parallel()

	parent, cancelParent := context.WithCancel(context.Background())

	segment, cancel := strategy.NoJournalSegmentContextForTest(parent)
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
	t.Parallel()

	parent, cancelParent := context.WithCancel(context.Background())
	cancelParent()

	segment, cancel := strategy.DurableJournalSegmentContextForTest(parent)
	defer cancel()

	if segment.Err() != nil {
		t.Fatalf("expected the segment context detached from parent cancellation, got %v", segment.Err())
	}

	if _, ok := segment.Deadline(); !ok {
		t.Fatalf("expected the segment context to carry a timeout")
	}
}
