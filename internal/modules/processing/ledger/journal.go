package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/strategy"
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

func (j *Journal) Prior(ctx context.Context, cc market.CandleClosed) (strategy.Prior, error) {
	processed, found, err := j.store.FindCandle(ctx, cc.EventID())
	if err != nil {
		return strategy.Prior{}, err
	}

	if !found {
		candle := cc.Candle()
		if err := j.sync.ensure(ctx, seriesKeyOf(&candle)); err != nil {
			return strategy.Prior{}, err
		}

		return strategy.Prior{Status: strategy.PriorNone}, nil
	}

	return decodePrior(processed)
}

func decodePrior(processed Processed) (strategy.Prior, error) {
	if processed.Disposition == DispositionObserved {
		return strategy.Prior{Status: strategy.PriorObserved}, nil
	}

	if processed.Recommendation.EventID == "" {
		return strategy.Prior{}, errors.New("ledger: decided candle has no stored recommendation")
	}

	recommendation, err := recommendationOfRecord(&processed.Recommendation)
	if err != nil {
		return strategy.Prior{}, fmt.Errorf("ledger: decode stored recommendation: %w", err)
	}

	status := strategy.PriorPending
	if processed.Published {
		status = strategy.PriorPublished
	}

	return strategy.Prior{Status: status, Recommendation: recommendation}, nil
}

func (j *Journal) Record(ctx context.Context, cc market.CandleClosed, recommendation strategy.Recommendation) error {
	candle := cc.Candle()
	key := seriesKeyOf(&candle)

	err := j.save(ctx, &cc, &recommendation)
	if err != nil {
		j.sync.markDirty(key)
	}

	return err
}

func (j *Journal) save(ctx context.Context, cc *market.CandleClosed, recommendation *strategy.Recommendation) error {
	candleValue := cc.Candle()

	snapshot, err := j.holder.Snapshot(seriesKeyOf(&candleValue))
	if err != nil {
		return fmt.Errorf("ledger: snapshot strategy state: %w", err)
	}

	candle, err := candleRecordOf(cc, DispositionDecided)
	if err != nil {
		return err
	}

	stored, err := recommendationRecordOf(cc.EventID(), recommendation)
	if err != nil {
		return err
	}

	return j.store.SaveDecision(ctx, DecisionRecord{
		Candle:         candle,
		Recommendation: stored,
		State:          stateRecordOf(snapshot, cc),
	})
}

func (j *Journal) MarkPublished(ctx context.Context, sourceEventID string) error {
	return j.store.MarkPublished(ctx, sourceEventID)
}

func candleRecordOf(cc *market.CandleClosed, disposition string) (CandleRecord, error) {
	candle := cc.Candle()
	instrument := candle.Instrument()

	return CandleRecord{
		SourceEventID:  cc.EventID(),
		CorrelationID:  cc.CorrelationID(),
		OccurredAt:     cc.OccurredAt(),
		RunID:          candle.RunID(),
		GroupID:        candle.GroupID(),
		Ticker:         instrument.Ticker,
		FIGI:           instrument.FIGI,
		Currency:       instrument.Currency,
		LotSize:        instrument.LotSize,
		Timeframe:      candle.Timeframe(),
		SequenceNumber: candle.SequenceNumber(),
		CandleTime:     candle.CandleTime(),
		TradingDate:    candle.ReportedTradingDate(),
		SessionPhase:   string(candle.SessionPhase()),
		Open:           candle.Open().Raw(),
		High:           candle.High().Raw(),
		Low:            candle.Low().Raw(),
		Close:          candle.Close().Raw(),
		Volume:         candle.Volume(),
		IsWarmup:       candle.IsWarmup(),
		Disposition:    disposition,
	}, nil
}

func recommendationRecordOf(
	sourceEventID string, recommendation *strategy.Recommendation,
) (RecommendationRecord, error) {
	decision := recommendation.Decision()

	return RecommendationRecord{
		RecommendationID:  recommendation.ID(),
		EventID:           recommendation.EventID(),
		SourceEventID:     sourceEventID,
		CorrelationID:     recommendation.CorrelationID(),
		CausationID:       recommendation.CausationID(),
		OccurredAt:        recommendation.OccurredAt(),
		ProcessingTime:    recommendation.ProcessingTime(),
		Producer:          recommendation.Producer(),
		AccountID:         recommendation.AccountID(),
		StrategyID:        recommendation.StrategyID(),
		GroupID:           recommendation.GroupID(),
		RunID:             recommendation.RunID(),
		Ticker:            recommendation.Ticker(),
		SequenceNumber:    recommendation.SequenceNumber(),
		Signal:            string(decision.Signal()),
		Confidence:        decision.Confidence(),
		SuggestedQuantity: decision.SuggestedQuantity(),
		DataQuality:       string(decision.DataQuality()),
		Reason:            decision.Reason(),
		Metadata:          nonEmptyMetadata(decision.Metadata()),
	}, nil
}

func recommendationOfRecord(record *RecommendationRecord) (strategy.Recommendation, error) {
	diagnostics, err := strategy.NewDiagnostics(record.Metadata)
	if err != nil {
		return strategy.Recommendation{}, err
	}

	decision, err := strategy.NewDecision(
		strategy.Signal(record.Signal),
		record.Confidence,
		record.SuggestedQuantity,
		strategy.DataQuality(record.DataQuality),
		record.Reason,
		"",
		0,
		false,
		"",
		diagnostics,
	)
	if err != nil {
		return strategy.Recommendation{}, err
	}

	return strategy.NewRecommendation(strategy.RecommendationSpec{
		ID:             record.RecommendationID,
		EventID:        record.EventID,
		SourceEventID:  record.SourceEventID,
		CorrelationID:  record.CorrelationID,
		OccurredAt:     record.OccurredAt,
		ProcessingTime: record.ProcessingTime,
		RunID:          record.RunID,
		Ticker:         record.Ticker,
		SequenceNumber: record.SequenceNumber,
		AccountID:      record.AccountID,
		StrategyID:     record.StrategyID,
		GroupID:        record.GroupID,
		Producer:       record.Producer,
		Decision:       decision,
	})
}

func nonEmptyMetadata(metadata map[string]any) map[string]any {
	if metadata == nil {
		return map[string]any{}
	}

	return metadata
}

func stateRecordOf(snapshot strategy.StateSnapshot, cc *market.CandleClosed) StateRecord {
	return StateRecord{
		Key:                snapshot.Key,
		Strategy:           snapshot.Strategy,
		State:              snapshot.State,
		LastSequenceNumber: cc.Candle().SequenceNumber(),
		LastSourceEventID:  cc.EventID(),
	}
}
