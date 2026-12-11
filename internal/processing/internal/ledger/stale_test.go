package ledger_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/ledger"
)

func TestStaleRecorderObservesAndRecordsObservedCandle(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	if err := p.observe(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.store.observations) != 1 {
		t.Fatalf("expected one observation, got %d", len(p.store.observations))
	}

	saved := p.store.observations[0]
	if saved.Candle.Disposition != ledger.DispositionObserved || saved.Candle.SourceEventID != "candle-1" {
		t.Fatalf("unexpected candle record %+v", saved.Candle)
	}

	if saved.State.Key != testSeriesKey || saved.State.LastSourceEventID != "candle-1" {
		t.Fatalf("unexpected state record %+v", saved.State)
	}

	if len(p.publisher.events) != 0 {
		t.Fatalf("expected no publication for an observed candle")
	}

	if _, err := p.reversion.Snapshot(testSeriesKey); err != nil {
		t.Fatalf("expected the reversion to have observed the candle: %v", err)
	}
}

func TestStaleRecorderSkipsAlreadyProcessedCandle(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	snapshotBefore, _ := p.reversion.Snapshot(testSeriesKey)

	if err := p.observe(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.store.observations) != 0 {
		t.Fatalf("expected no observation for an already processed candle")
	}

	snapshotAfter, _ := p.reversion.Snapshot(testSeriesKey)
	if !reflect.DeepEqual(snapshotBefore.State, snapshotAfter.State) {
		t.Fatalf("expected the state to stay untouched")
	}

	if !strings.Contains(p.logs.String(), "candle already processed") {
		t.Fatalf("expected already processed log, got %q", p.logs.String())
	}
}

func TestStaleRecorderLeavesUnpublishedRecommendationUnpublished(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	p.publisher.err = errBoom
	if err := p.decide(t, 1, 100); err == nil {
		t.Fatalf("expected the produce failure")
	}

	p.publisher.err = nil

	if err := p.observe(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.publisher.events) != 0 || len(p.store.marked) != 0 {
		t.Fatalf("expected a stale redelivery not to republish, got %d publications", len(p.publisher.events))
	}
}

func TestStaleRecorderPersistsObservationOutsideParentCancellation(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cc := candleOf(1, 100)

	if err := p.stale.HandleCandle(ctx, cc); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(p.store.observations) != 1 {
		t.Fatalf("expected the observation to be saved, got %d", len(p.store.observations))
	}

	if p.store.observationCtxErr != nil {
		t.Fatalf("expected SaveObservation to run on a context detached from parent cancellation, got %v", p.store.observationCtxErr)
	}

	if _, ok := p.store.observationCtx.Deadline(); !ok {
		t.Fatalf("expected the persist context to carry a timeout")
	}
}

func TestStaleRecorderPropagatesFindError(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.findErr = errBoom

	if err := p.observe(t, 1, 100); !errors.Is(err, errBoom) {
		t.Fatalf("expected the find error, got %v", err)
	}
}

func TestStaleRecorderPropagatesSaveErrorAndForgetsSeries(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.saveObservationErr = errBoom

	if err := p.observe(t, 1, 100); !errors.Is(err, errBoom) {
		t.Fatalf("expected the save error, got %v", err)
	}

	if _, err := p.reversion.Snapshot(testSeriesKey); err == nil {
		t.Fatalf("expected the series to be forgotten after a failed write")
	}

	if !p.sync.IsDirtyForTest(testSeriesKey) {
		t.Fatalf("expected the series to be marked dirty")
	}
}

func TestStaleRecorderDuplicateSaveReturnsNil(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	p.store.saveObservationErr = ledger.ErrAlreadyRecorded

	if err := p.observe(t, 1, 100); err != nil {
		t.Fatalf("expected nil for a duplicate observation, got %v", err)
	}

	if !p.sync.IsDirtyForTest(testSeriesKey) {
		t.Fatalf("expected the series to be marked dirty after a duplicate")
	}
}
