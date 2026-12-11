package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
)

const persistTimeout = 8 * time.Second

type observationSaver interface {
	SaveObservation(ctx context.Context, record ObservationRecord) error
}

type staleStore interface {
	candleFinder
	observationSaver
}

type observedState interface {
	snapshotter
	Observe(candle market.Candle)
}

type StaleRecorder struct {
	store  staleStore
	state  observedState
	sync   *SeriesSync
	logger *slog.Logger
}

func NewStaleRecorder(store staleStore, state observedState, sync *SeriesSync, logger *slog.Logger) *StaleRecorder {
	return &StaleRecorder{store: store, state: state, sync: sync, logger: logger}
}

func (r *StaleRecorder) log() *slog.Logger {
	if r.logger != nil {
		return r.logger
	}

	return slog.Default()
}

func (r *StaleRecorder) HandleCandle(ctx context.Context, cc market.CandleClosed) error {
	_, found, err := r.store.FindCandle(ctx, cc.EventID())
	if err != nil {
		return err
	}

	if found {
		r.logAlreadyProcessed(&cc)

		return nil
	}

	candle := cc.Candle()
	key := seriesKeyOf(&candle)

	if ensureErr := r.sync.ensure(ctx, key); ensureErr != nil {
		return ensureErr
	}

	r.state.Observe(cc.Candle())

	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()

	err = r.save(persistCtx, &cc, key)
	if err == nil {
		return nil
	}

	r.sync.markDirty(key)

	if errors.Is(err, ErrAlreadyRecorded) {
		r.logAlreadyProcessed(&cc)

		return nil
	}

	return err
}

func (r *StaleRecorder) save(ctx context.Context, cc *market.CandleClosed, key market.SeriesKey) error {
	snapshot, err := r.state.Snapshot(key)
	if err != nil {
		return fmt.Errorf("ledger: snapshot strategy state: %w", err)
	}

	candle, err := candleRecordOf(cc, DispositionObserved)
	if err != nil {
		return err
	}

	return r.store.SaveObservation(ctx, ObservationRecord{
		Candle: candle,
		State:  stateRecordOf(snapshot, cc),
	})
}

func (r *StaleRecorder) logAlreadyProcessed(cc *market.CandleClosed) {
	candle := cc.Candle()
	r.log().Info("candle already processed",
		"eventId", cc.EventID(),
		"runId", candle.RunID(),
		"ticker", candle.Instrument().Ticker,
		"sequenceNumber", candle.SequenceNumber(),
	)
}
