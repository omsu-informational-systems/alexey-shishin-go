package ledger

import "github.com/omsu-informational-systems/alexey-shishin/internal/strategy"

func PriorOf(processed Processed) (strategy.Prior, error) {
	return priorOf(processed)
}

func NewRestoreTestStore(states []StateRecord, lastSeq int64, found bool) restoreStore {
	store := newFakeStore()
	store.statesList = states
	store.lastSequence = lastSeq
	store.lastSequenceFound = found

	return store
}

func NewRestoreTestSequenceRestorer() *fakeSequenceRestorer {
	return &fakeSequenceRestorer{}
}

func RestoreTestSequenceRestorerCalls(restorer *fakeSequenceRestorer) []int64 {
	return restorer.calls
}
