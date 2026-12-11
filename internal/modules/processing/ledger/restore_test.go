package ledger_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

type fakeSequenceRestorer struct {
	calls []int64
}

func (f *fakeSequenceRestorer) RestoreLastProcessedSequenceNumber(seq int64) {
	f.calls = append(f.calls, seq)
}

type fakeStateRestorer struct {
	restored []strategy.StateSnapshot
	failOn   string
}

func (f *fakeStateRestorer) Restore(snapshot strategy.StateSnapshot) error {
	if snapshot.Key.Ticker == f.failOn {
		return errBoom
	}

	f.restored = append(f.restored, snapshot)

	return nil
}

func stateRecordFor(ticker string) ledger.StateRecord {
	return ledger.StateRecord{
		Key:      market.SeriesKey{RunID: "run-1", Ticker: ticker},
		Strategy: "vwap-reversion",
		State:    testState{name: "vwap-reversion", data: []byte(`{"version":1}`)},
	}
}

func newRestorer(store *fakeStore, state *fakeStateRestorer, seq *fakeSequenceRestorer, logs *bytes.Buffer) *ledger.Restorer {
	return &ledger.Restorer{Store: store, State: state, Sequence: seq, Logger: slog.New(slog.NewTextHandler(logs, nil))}
}

func TestRestorerRestoresEverySeriesAndLastSequenceNumber(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	store.statesList = []ledger.StateRecord{stateRecordFor("SBER"), stateRecordFor("GAZP")}
	store.lastSequence, store.lastSequenceFound = 77, true
	state, seq, logs := &fakeStateRestorer{}, &fakeSequenceRestorer{}, &bytes.Buffer{}

	if err := newRestorer(store, state, seq, logs).Restore(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(state.restored) != 2 {
		t.Fatalf("expected 2 restored series, got %d", len(state.restored))
	}

	restoredState, ok := state.restored[0].State.(testState)
	if !ok || string(restoredState.data) != `{"version":1}` || state.restored[0].Strategy != "vwap-reversion" {
		t.Fatalf("unexpected snapshot passed to Restore: %+v", state.restored[0])
	}

	if len(seq.calls) != 1 || seq.calls[0] != 77 {
		t.Fatalf("expected last sequence number 77 to be restored, got %v", seq.calls)
	}

	out := logs.String()
	for _, want := range []string{"strategy state restored", "series=2", "skipped=0", "lastProcessedSequenceNumber=77"} {
		if !strings.Contains(out, want) {
			t.Fatalf("expected log to contain %q, got %q", want, out)
		}
	}
}

func TestRestorerSkipsBrokenRecordAndCountsIt(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	store.statesList = []ledger.StateRecord{stateRecordFor("SBER"), stateRecordFor("BAD"), stateRecordFor("GAZP")}
	state, seq, logs := &fakeStateRestorer{failOn: "BAD"}, &fakeSequenceRestorer{}, &bytes.Buffer{}

	if err := newRestorer(store, state, seq, logs).Restore(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(state.restored) != 2 {
		t.Fatalf("expected the two healthy series to be restored, got %d", len(state.restored))
	}

	out := logs.String()
	if !strings.Contains(out, "series=2") || !strings.Contains(out, "skipped=1") || !strings.Contains(out, "level=WARN") {
		t.Fatalf("expected series=2 skipped=1 and a warn, got %q", out)
	}
}

func TestRestorerOnEmptyDatabaseLogsZeroSeries(t *testing.T) {
	t.Parallel()

	store := newFakeStore()
	state, seq, logs := &fakeStateRestorer{}, &fakeSequenceRestorer{}, &bytes.Buffer{}

	if err := newRestorer(store, state, seq, logs).Restore(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(seq.calls) != 0 {
		t.Fatalf("expected no sequence restore on an empty database, got %v", seq.calls)
	}

	out := logs.String()
	if !strings.Contains(out, "strategy state restored") || !strings.Contains(out, "series=0") || !strings.Contains(out, "skipped=0") {
		t.Fatalf("expected the restored log with series=0, got %q", out)
	}
}

func TestRestorerPropagatesStoreErrors(t *testing.T) {
	t.Parallel()

	cases := map[string]func(*fakeStore){
		"states":   func(s *fakeStore) { s.loadStatesErr = errBoom },
		"sequence": func(s *fakeStore) { s.lastSequenceErr = errBoom },
	}

	for name, configure := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			store := newFakeStore()
			configure(store)

			err := newRestorer(store, &fakeStateRestorer{}, &fakeSequenceRestorer{}, &bytes.Buffer{}).Restore(context.Background())

			if !errors.Is(err, errBoom) {
				t.Fatalf("expected the store error, got %v", err)
			}
		})
	}
}
