package ledger

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/processing/internal/strategy"
)

type statesLoader interface {
	LoadStates(ctx context.Context) ([]StateRecord, error)
}

type lastSequenceSource interface {
	LastProcessedSequenceNumber(ctx context.Context) (SequenceLookup, error)
}

type restoreStore interface {
	statesLoader
	lastSequenceSource
}

type stateRestorer interface {
	Restore(snapshot strategy.StateSnapshot) error
}

type sequenceRestorer interface {
	RestoreLastProcessedSequenceNumber(seq int64)
}

type Restorer struct {
	Store    restoreStore
	State    stateRestorer
	Sequence sequenceRestorer
	Logger   *slog.Logger
}

func (r *Restorer) log() *slog.Logger {
	if r.Logger != nil {
		return r.Logger
	}

	return slog.Default()
}

func (r *Restorer) Restore(ctx context.Context) error {
	records, err := r.Store.LoadStates(ctx)
	if err != nil {
		return fmt.Errorf("ledger: load strategy states: %w", err)
	}

	outcome := r.restoreStates(records)

	lookup, err := r.Store.LastProcessedSequenceNumber(ctx)
	if err != nil {
		return fmt.Errorf("ledger: load last processed sequence number: %w", err)
	}

	var lastProcessed any

	if lookup.Found {
		r.Sequence.RestoreLastProcessedSequenceNumber(lookup.Value)
		lastProcessed = lookup.Value
	}

	r.log().Info("strategy state restored",
		"series", outcome.Restored,
		"skipped", outcome.Skipped,
		"lastProcessedSequenceNumber", lastProcessed,
	)

	return nil
}

type restoreOutcome struct {
	Restored int
	Skipped  int
}

func (r *Restorer) restoreStates(records []StateRecord) restoreOutcome {
	outcome := restoreOutcome{}

	for _, record := range records {
		snapshot := strategy.StateSnapshot{Key: record.Key, Strategy: record.Strategy, State: record.State}
		if restoreErr := r.State.Restore(snapshot); restoreErr != nil {
			outcome.Skipped++

			r.log().Warn("strategy state record skipped",
				"runId", record.Key.RunID,
				"ticker", record.Key.Ticker,
				"error", restoreErr.Error(),
			)

			continue
		}

		outcome.Restored++
	}

	return outcome
}
