package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omsu-informational-systems/alexey-shishin/internal/ledger"
	"github.com/omsu-informational-systems/alexey-shishin/internal/strategy"
)

const operationTimeout = 5 * time.Second

const (
	insertCandleSQL = `
insert into candles (
    source_event_id, correlation_id, occurred_at, run_id, ticker, sequence_number,
    candle_time, trading_date, session_phase, payload, disposition
) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`

	insertRecommendationSQL = `
insert into recommendations (
    recommendation_id, event_id, source_event_id, run_id, ticker, sequence_number,
    signal, confidence, suggested_quantity, data_quality, reason, envelope
) values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`

	upsertStateSQL = `
insert into strategy_state (run_id, ticker, strategy, state, last_sequence_number, last_source_event_id)
values ($1, $2, $3, $4, $5, $6)
on conflict (run_id, ticker) do update set
    strategy = excluded.strategy,
    state = excluded.state,
    last_sequence_number = excluded.last_sequence_number,
    last_source_event_id = excluded.last_source_event_id,
    updated_at = now()`

	findCandleSQL = `
select c.disposition, r.envelope, r.published_at is not null
from candles c
left join recommendations r on r.source_event_id = c.source_event_id
where c.source_event_id = $1`

	markPublishedSQL = `
update recommendations set published_at = now()
where source_event_id = $1 and published_at is null`

	loadStateSQL = `
select strategy, state, last_sequence_number, last_source_event_id
from strategy_state
where run_id = $1 and ticker = $2`

	loadStatesSQL = `
select run_id, ticker, strategy, state, last_sequence_number, last_source_event_id
from strategy_state
order by run_id, ticker`

	lastSequenceSQL = `
select sequence_number from candles order by processed_at desc limit 1`
)

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(db *DB) *Store {
	return &Store{pool: db.Pool()}
}

func (s *Store) SaveDecision(ctx context.Context, record ledger.DecisionRecord) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := insertCandle(ctx, tx, record.Candle); err != nil {
			return err
		}
		if err := insertRecommendation(ctx, tx, record.Recommendation); err != nil {
			return err
		}
		return upsertState(ctx, tx, record.State)
	})
	return classify("save decision", err)
}

func (s *Store) SaveObservation(ctx context.Context, record ledger.ObservationRecord) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := insertCandle(ctx, tx, record.Candle); err != nil {
			return err
		}
		return upsertState(ctx, tx, record.State)
	})
	return classify("save observation", err)
}

func (s *Store) MarkPublished(ctx context.Context, sourceEventID string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	_, err := s.pool.Exec(ctx, markPublishedSQL, sourceEventID)
	return classify("mark published", err)
}

func (s *Store) FindCandle(ctx context.Context, sourceEventID string) (ledger.Processed, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	var processed ledger.Processed
	var envelope []byte
	err := s.pool.QueryRow(ctx, findCandleSQL, sourceEventID).Scan(&processed.Disposition, &envelope, &processed.Published)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Processed{}, false, nil
	}
	if err != nil {
		return ledger.Processed{}, false, classify("find candle", err)
	}
	processed.Envelope = envelope
	return processed, true, nil
}

func (s *Store) LoadState(ctx context.Context, key strategy.SeriesKey) (ledger.StateRecord, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	record := ledger.StateRecord{Key: key}
	var state []byte
	err := s.pool.QueryRow(ctx, loadStateSQL, key.RunID, key.Ticker).
		Scan(&record.Strategy, &state, &record.LastSequenceNumber, &record.LastSourceEventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.StateRecord{}, false, nil
	}
	if err != nil {
		return ledger.StateRecord{}, false, classify("load state", err)
	}
	record.State = state
	return record, true, nil
}

func (s *Store) LoadStates(ctx context.Context) ([]ledger.StateRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	rows, err := s.pool.Query(ctx, loadStatesSQL)
	if err != nil {
		return nil, classify("load states", err)
	}
	defer rows.Close()

	var records []ledger.StateRecord
	for rows.Next() {
		var record ledger.StateRecord
		var state []byte
		if err := rows.Scan(&record.Key.RunID, &record.Key.Ticker, &record.Strategy, &state, &record.LastSequenceNumber, &record.LastSourceEventID); err != nil {
			return nil, classify("scan state", err)
		}
		record.State = state
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, classify("load states", err)
	}
	return records, nil
}

func (s *Store) LastProcessedSequenceNumber(ctx context.Context) (int64, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	var sequence int64
	err := s.pool.QueryRow(ctx, lastSequenceSQL).Scan(&sequence)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, classify("load last sequence number", err)
	}
	return sequence, true, nil
}

func insertCandle(ctx context.Context, tx pgx.Tx, record ledger.CandleRecord) error {
	_, err := tx.Exec(ctx, insertCandleSQL,
		record.SourceEventID, record.CorrelationID, record.OccurredAt, record.RunID, record.Ticker,
		record.SequenceNumber, record.CandleTime, record.TradingDate, record.SessionPhase,
		record.Payload, record.Disposition,
	)
	return err
}

func insertRecommendation(ctx context.Context, tx pgx.Tx, record ledger.RecommendationRecord) error {
	_, err := tx.Exec(ctx, insertRecommendationSQL,
		record.RecommendationID, record.EventID, record.SourceEventID, record.RunID, record.Ticker,
		record.SequenceNumber, record.Signal, record.Confidence, record.SuggestedQuantity,
		record.DataQuality, record.Reason, record.Envelope,
	)
	return err
}

func upsertState(ctx context.Context, tx pgx.Tx, record ledger.StateRecord) error {
	_, err := tx.Exec(ctx, upsertStateSQL,
		record.Key.RunID, record.Key.Ticker, record.Strategy, record.State,
		record.LastSequenceNumber, record.LastSourceEventID,
	)
	return err
}
