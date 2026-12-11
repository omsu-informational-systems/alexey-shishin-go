package ledger_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

type writeStep struct {
	observe bool
	fail    bool
	price   float64
}

func (s writeStep) name() string {
	kind := "decide"
	if s.observe {
		kind = "observe"
	}

	if s.fail {
		return kind + "-fails"
	}

	return kind
}

func TestResyncAfterFailedWriteMatchesReversionRestoredFromSnapshotBeforeFailure(t *testing.T) {
	t.Parallel()

	scenarios := [][]writeStep{
		{{false, false, 100}, {true, true, 101}, {false, false, 102}},
		{{true, false, 100}, {false, true, 101}, {false, false, 102}},
		{{false, false, 100}, {false, true, 101}, {false, false, 102}},
		{{true, false, 100}, {true, true, 101}, {false, false, 102}},
		{{false, true, 100}, {false, false, 101}},
		{{true, true, 100}, {false, false, 101}},
		{{false, false, 100}, {false, false, 101}, {true, true, 90}, {false, false, 92}},
		{{false, false, 100}, {false, false, 101}, {false, true, 90}, {true, false, 91}, {false, false, 92}},
	}

	for _, steps := range scenarios {
		name := ""

		var nameSb43 strings.Builder

		for _, step := range steps {
			nameSb43.WriteString(step.name() + "/")
		}

		name += nameSb43.String()

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			p := newPipeline(t)
			reference := newReversion(t)

			for i, step := range steps[:len(steps)-1] {
				n := i + 1

				if step.fail && step.observe {
					p.store.saveObservationErr = errBoom
				}

				if step.fail && !step.observe {
					p.store.saveDecisionErr = errBoom
				}

				var err error
				if step.observe {
					err = p.observe(t, n, step.price)
				} else {
					err = p.decide(t, n, step.price)
				}

				if step.fail != (err != nil) {
					t.Fatalf("step %d (%s): unexpected error state %v", n, step.name(), err)
				}

				if step.fail {
					continue
				}

				cc := candleOf(n, step.price)
				if step.observe {
					reference.Observe(cc.Candle())
				} else {
					reference.Advance(cc.Candle())
				}
			}

			last := steps[len(steps)-1]

			n := len(steps)
			if err := p.decide(t, n, last.price); err != nil {
				t.Fatalf("final decide: %v", err)
			}

			got := decisionDigest(t, p.publisher.last(t))

			want := referenceDigest(t, reference, n, last.price)
			if got != want {
				t.Fatalf("decision after a failed write differs from the reversion restored before the failure\ngot:  %s\nwant: %s", got, want)
			}
		})
	}
}

func TestResyncLoadsStateOnlyOncePerFailure(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	p.store.saveDecisionErr = errBoom
	if err := p.decide(t, 2, 101); err == nil {
		t.Fatalf("expected the failure")
	}

	before := p.store.loadStateCalls

	for n := 3; n <= 5; n++ {
		if err := p.decide(t, n, 100); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if got := p.store.loadStateCalls - before; got != 1 {
		t.Fatalf("expected exactly one LoadState for three following candles, got %d", got)
	}
}

func TestResyncDoesNotLoadStateForCleanSeries(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	for n := 1; n <= 3; n++ {
		if err := p.decide(t, n, 100); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	if p.store.loadStateCalls != 0 {
		t.Fatalf("expected no LoadState without failures, got %d", p.store.loadStateCalls)
	}
}

func TestResyncKeepsSeriesDirtyUntilLoadSucceeds(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)
	if err := p.decide(t, 1, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	p.store.saveDecisionErr = errBoom
	if err := p.decide(t, 2, 101); err == nil {
		t.Fatalf("expected the failure")
	}

	p.store.loadStateErr = errBoom
	if err := p.decide(t, 3, 102); !errors.Is(err, errBoom) {
		t.Fatalf("expected the load error to surface, got %v", err)
	}

	p.store.loadStateErr = nil

	if err := p.decide(t, 3, 102); err != nil {
		t.Fatalf("unexpected error after the store recovered: %v", err)
	}

	if p.sync.IsDirtyForTest(testSeriesKey) {
		t.Fatalf("expected the series to be clean after a successful resync")
	}

	if len(p.publisher.events) != 2 {
		t.Fatalf("expected two publications, got %d", len(p.publisher.events))
	}
}

func TestResyncForgetsSeriesWithoutStoredStateAndStartsFresh(t *testing.T) {
	t.Parallel()

	p := newPipeline(t)

	p.store.saveDecisionErr = errBoom
	if err := p.decide(t, 1, 100); err == nil {
		t.Fatalf("expected the failure")
	}

	if _, err := p.reversion.Snapshot(testSeriesKey); err == nil {
		t.Fatalf("expected the in-memory series to be forgotten after a failed write")
	}

	if err := p.decide(t, 2, 100); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if size := p.publisher.last(t).Metadata["windowSize"]; size != float64(1) {
		t.Fatalf("expected a fresh window of size 1, got %v", size)
	}
}

type corruptHolder struct {
	forgotten []market.SeriesKey
}

func (*corruptHolder) Restore(strategy.StateSnapshot) error { return errBoom }

func (h *corruptHolder) Forget(key market.SeriesKey) { h.forgotten = append(h.forgotten, key) }

func TestResyncSkipsCorruptStoredStateAndCleansSeries(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	store.states[testSeriesKey] = ledger.StateRecord{Key: testSeriesKey, Strategy: "vwap-reversion"}
	holder := &corruptHolder{}
	sync := ledger.NewSeriesSync(holder, store, nil)
	sync.MarkDirtyForTest(testSeriesKey)

	if err := sync.EnsureForTest(context.Background(), testSeriesKey); err != nil {
		t.Fatalf("expected a corrupt record to be skipped, got %v", err)
	}

	if sync.IsDirtyForTest(testSeriesKey) {
		t.Fatalf("expected the series to be clean after skipping the corrupt record")
	}

	if len(holder.forgotten) != 1 {
		t.Fatalf("expected one Forget, got %v", holder.forgotten)
	}
}
