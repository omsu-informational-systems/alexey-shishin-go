package ledger

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/omsu-informational-systems/alexey-shishin/internal/events"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

type candleFinder interface {
	FindCandle(ctx context.Context, sourceEventID string) (Processed, bool, error)
}

type decisionSaver interface {
	SaveDecision(ctx context.Context, record DecisionRecord) error
}

type publicationMarker interface {
	MarkPublished(ctx context.Context, sourceEventID string) error
}

type journalStore interface {
	candleFinder
	decisionSaver
	publicationMarker
}

type Journal struct {
	store  journalStore
	holder snapshotter
	sync   *SeriesSync
}

func NewJournal(store journalStore, holder snapshotter, sync *SeriesSync) *Journal {
	return &Journal{store: store, holder: holder, sync: sync}
}

func (j *Journal) Prior(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload) (strategy.Prior, error) {
	processed, found, err := j.store.FindCandle(ctx, env.EventID)
	if err != nil {
		return strategy.Prior{}, err
	}
	if !found {
		if err := j.sync.ensure(ctx, seriesKeyOf(payload)); err != nil {
			return strategy.Prior{}, err
		}
		return strategy.Prior{Status: strategy.PriorNone}, nil
	}
	return priorOf(processed)
}

func priorOf(processed Processed) (strategy.Prior, error) {
	if processed.Disposition == DispositionObserved {
		return strategy.Prior{Status: strategy.PriorObserved}, nil
	}
	if len(processed.Envelope) == 0 {
		return strategy.Prior{}, fmt.Errorf("ledger: decided candle has no stored recommendation")
	}

	var stored events.Envelope
	if err := json.Unmarshal(processed.Envelope, &stored); err != nil {
		return strategy.Prior{}, fmt.Errorf("ledger: decode stored recommendation: %w", err)
	}

	status := strategy.PriorPending
	if processed.Published {
		status = strategy.PriorPublished
	}
	return strategy.Prior{Status: status, Recommendation: stored}, nil
}

func (j *Journal) Record(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload, recommendation events.Envelope) error {
	key := seriesKeyOf(payload)

	err := j.save(ctx, env, payload, recommendation)
	if err != nil {
		j.sync.markDirty(key)
	}
	return err
}

func (j *Journal) save(ctx context.Context, env events.Envelope, payload events.CandleClosedPayload, recommendation events.Envelope) error {
	snapshot, err := j.holder.Snapshot(seriesKeyOf(payload))
	if err != nil {
		return fmt.Errorf("ledger: snapshot strategy state: %w", err)
	}

	candle, err := candleRecordOf(env, payload, DispositionDecided)
	if err != nil {
		return err
	}
	stored, err := recommendationRecordOf(env, recommendation)
	if err != nil {
		return err
	}

	return j.store.SaveDecision(ctx, DecisionRecord{
		Candle:         candle,
		Recommendation: stored,
		State:          stateRecordOf(snapshot, env, payload),
	})
}

func (j *Journal) MarkPublished(ctx context.Context, sourceEventID string) error {
	return j.store.MarkPublished(ctx, sourceEventID)
}

func candleRecordOf(env events.Envelope, payload events.CandleClosedPayload, disposition string) (CandleRecord, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return CandleRecord{}, fmt.Errorf("ledger: encode candle payload: %w", err)
	}
	return CandleRecord{
		SourceEventID:  env.EventID,
		CorrelationID:  env.CorrelationID,
		OccurredAt:     env.OccurredAt,
		RunID:          payload.RunID,
		Ticker:         payload.Instrument.Ticker,
		SequenceNumber: payload.SequenceNumber,
		CandleTime:     payload.CandleTime,
		TradingDate:    payload.TradingDate,
		SessionPhase:   payload.SessionPhase,
		Payload:        raw,
		Disposition:    disposition,
	}, nil
}

func recommendationRecordOf(env events.Envelope, recommendation events.Envelope) (RecommendationRecord, error) {
	var payload events.RecommendationCreatedPayload
	if err := recommendation.DecodePayload(&payload); err != nil {
		return RecommendationRecord{}, err
	}
	raw, err := json.Marshal(recommendation)
	if err != nil {
		return RecommendationRecord{}, fmt.Errorf("ledger: encode recommendation: %w", err)
	}
	return RecommendationRecord{
		RecommendationID:  payload.RecommendationID,
		EventID:           recommendation.EventID,
		SourceEventID:     env.EventID,
		RunID:             payload.RunID,
		Ticker:            payload.Instrument,
		SequenceNumber:    payload.SequenceNumber,
		Signal:            payload.Signal,
		Confidence:        payload.Confidence,
		SuggestedQuantity: payload.SuggestedQuantity,
		DataQuality:       payload.DataQuality,
		Reason:            payload.Reason,
		Envelope:          raw,
	}, nil
}

func stateRecordOf(snapshot strategy.StateSnapshot, env events.Envelope, payload events.CandleClosedPayload) StateRecord {
	return StateRecord{
		Key:                snapshot.Key,
		Strategy:           snapshot.Strategy,
		State:              snapshot.Data,
		LastSequenceNumber: payload.SequenceNumber,
		LastSourceEventID:  env.EventID,
	}
}
