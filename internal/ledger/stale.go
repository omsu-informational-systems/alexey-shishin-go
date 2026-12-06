package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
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
	Observe(payload events.CandleClosedPayload)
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

func (r *StaleRecorder) HandleCandle(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) error {
	_, found, err := r.store.FindCandle(ctx, env.EventID)
	if err != nil {
		return err
	}
	if found {
		r.logAlreadyProcessed(env, payload)
		return nil
	}

	key := seriesKeyOf(payload)
	if err := r.sync.ensure(ctx, key); err != nil {
		return err
	}

	r.state.Observe(payload)

	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), persistTimeout)
	defer cancel()

	err = r.save(persistCtx, env, payload, key)
	if err == nil {
		return nil
	}

	r.sync.markDirty(key)
	if errors.Is(err, ErrAlreadyRecorded) {
		r.logAlreadyProcessed(env, payload)
		return nil
	}
	return err
}

func (r *StaleRecorder) save(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload, key strategy.SeriesKey) error {
	snapshot, err := r.state.Snapshot(key)
	if err != nil {
		return fmt.Errorf("ledger: snapshot strategy state: %w", err)
	}
	candle, err := candleRecordOf(env, payload, DispositionObserved)
	if err != nil {
		return err
	}
	return r.store.SaveObservation(ctx, ObservationRecord{
		Candle: candle,
		State:  stateRecordOf(snapshot, env, payload),
	})
}

func (r *StaleRecorder) logAlreadyProcessed(env events.Envelope, payload events.CandleClosedPayload) {
	r.log().Info("candle already processed",
		"eventId", env.EventID,
		"runId", payload.RunID,
		"ticker", payload.Instrument.Ticker,
		"sequenceNumber", payload.SequenceNumber,
	)
}
