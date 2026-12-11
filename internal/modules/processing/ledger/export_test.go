package ledger

import (
	"context"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
)

func PriorOf(processed Processed) (strategy.Prior, error) {
	return decodePrior(processed)
}

func MetadataOrEmpty(metadata map[string]any) map[string]any {
	return nonEmptyMetadata(metadata)
}

type testRestoreStore struct {
	states       []StateRecord
	lastSequence int64
	found        bool
}

func (s testRestoreStore) LoadStates(context.Context) ([]StateRecord, error) {
	return s.states, nil
}

func (s testRestoreStore) LastProcessedSequenceNumber(context.Context) (SequenceLookup, error) {
	return SequenceLookup{Value: s.lastSequence, Found: s.found}, nil
}

func NewRestoreTestStore(states []StateRecord, lastSeq int64, found bool) restoreStore {
	return testRestoreStore{states: states, lastSequence: lastSeq, found: found}
}

type testSequenceRestorer struct {
	calls []int64
}

func (f *testSequenceRestorer) RestoreLastProcessedSequenceNumber(seq int64) {
	f.calls = append(f.calls, seq)
}

func NewRestoreTestSequenceRestorer() *testSequenceRestorer {
	return &testSequenceRestorer{}
}

func RestoreTestSequenceRestorerCalls(restorer *testSequenceRestorer) []int64 {
	return restorer.calls
}

func (s *SeriesSync) IsDirtyForTest(key market.SeriesKey) bool {
	return s.isDirty(key)
}

func (s *SeriesSync) MarkDirtyForTest(key market.SeriesKey) {
	s.markDirty(key)
}

func (s *SeriesSync) EnsureForTest(ctx context.Context, key market.SeriesKey) error {
	return s.ensure(ctx, key)
}

func NewRetryingHandlerForTest(
	next interface {
		HandleCandle(ctx context.Context, cc market.CandleClosed) error
	},
	logger *slog.Logger,
	sleep func(ctx context.Context, d time.Duration) error,
) *RetryingHandler {
	return &RetryingHandler{Next: next, Logger: logger, sleep: sleep}
}
