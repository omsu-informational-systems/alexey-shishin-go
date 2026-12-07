package ledger

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

type statesLoader interface {
	LoadStates(ctx context.Context) ([]StateRecord, error)
}

type lastSequenceSource interface {
	LastProcessedSequenceNumber(ctx context.Context) (int64, bool, error)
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

	restored, skipped := 0, 0

	for _, record := range records {
		snapshot := strategy.StateSnapshot{Key: record.Key, Strategy: record.Strategy, State: record.State}
		if err := r.State.Restore(snapshot); err != nil {
			skipped++

			r.log().Warn("strategy state record skipped",
				"runId", record.Key.RunID,
				"ticker", record.Key.Ticker,
				"error", err.Error(),
			)

			continue
		}

		restored++
	}

	last, found, err := r.Store.LastProcessedSequenceNumber(ctx)
	if err != nil {
		return fmt.Errorf("ledger: load last processed sequence number: %w", err)
	}

	var lastProcessed any

	if found {
		r.Sequence.RestoreLastProcessedSequenceNumber(last)
		lastProcessed = last
	}

	r.log().Info("strategy state restored",
		"series", restored,
		"skipped", skipped,
		"lastProcessedSequenceNumber", lastProcessed,
	)

	return nil
}
