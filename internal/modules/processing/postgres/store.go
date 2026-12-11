package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/market/market"
	"github.com/omsu-informational-systems/alexey-shishin/internal/modules/processing/ledger"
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
	pool  *pgxpool.Pool
	codec ledger.StateCodec
}

func NewStore(db *DB, codec ledger.StateCodec) *Store {
	return &Store{pool: db.Pool(), codec: codec}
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

		return s.upsertState(ctx, tx, &record.State)
	})

	return classifyError("save decision", err)
}

func (s *Store) SaveObservation(ctx context.Context, record ledger.ObservationRecord) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := insertCandle(ctx, tx, record.Candle); err != nil {
			return err
		}

		return s.upsertState(ctx, tx, &record.State)
	})

	return classifyError("save observation", err)
}

func (s *Store) MarkPublished(ctx context.Context, sourceEventID string) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	_, err := s.pool.Exec(ctx, markPublishedSQL, sourceEventID)

	return classifyError("mark published", err)
}

func (s *Store) FindCandle(ctx context.Context, sourceEventID string) (ledger.Processed, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	var (
		processed ledger.Processed
		envelope  []byte
	)

	err := s.pool.QueryRow(ctx, findCandleSQL, sourceEventID).Scan(&processed.Disposition, &envelope, &processed.Published)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.Processed{}, false, nil
	}

	if err != nil {
		return ledger.Processed{}, false, classifyError("find candle", err)
	}

	if len(envelope) > 0 {
		var recommendation ledger.RecommendationRecord
		if err := decodeRecommendationEnvelope(envelope, &recommendation); err != nil {
			return ledger.Processed{}, false, classifyError("decode recommendation", err)
		}

		processed.Recommendation = recommendation
	}

	return processed, true, nil
}

func (s *Store) LoadState(ctx context.Context, key market.SeriesKey) (ledger.StateRecord, bool, error) {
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
		return ledger.StateRecord{}, false, classifyError("load state", err)
	}

	decoded, err := s.codec.Decode(record.Strategy, state)
	if err != nil {
		return ledger.StateRecord{}, false, classifyError("decode state", err)
	}

	record.State = decoded

	return record, true, nil
}

func (s *Store) LoadStates(ctx context.Context) ([]ledger.StateRecord, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	rows, err := s.pool.Query(ctx, loadStatesSQL)
	if err != nil {
		return nil, classifyError("load states", err)
	}
	defer rows.Close()

	var records []ledger.StateRecord

	for rows.Next() {
		var (
			record ledger.StateRecord
			state  []byte
		)

		scanErr := rows.Scan(
			&record.Key.RunID, &record.Key.Ticker, &record.Strategy,
			&state, &record.LastSequenceNumber, &record.LastSourceEventID,
		)
		if scanErr != nil {
			return nil, classifyError("scan state", scanErr)
		}

		decoded, err := s.codec.Decode(record.Strategy, state)
		if err != nil {
			return nil, classifyError("decode state", err)
		}

		record.State = decoded
		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, classifyError("load states", err)
	}

	return records, nil
}

func (s *Store) LastProcessedSequenceNumber(ctx context.Context) (ledger.SequenceLookup, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()

	var sequence int64

	err := s.pool.QueryRow(ctx, lastSequenceSQL).Scan(&sequence)
	if errors.Is(err, pgx.ErrNoRows) {
		return ledger.SequenceLookup{}, nil
	}

	if err != nil {
		return ledger.SequenceLookup{}, classifyError("load last sequence number", err)
	}

	return ledger.SequenceLookup{Value: sequence, Found: true}, nil
}

func insertCandle(ctx context.Context, tx pgx.Tx, record ledger.CandleRecord) error {
	payload, err := encodeCandlePayload(&record)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, insertCandleSQL,
		record.SourceEventID, record.CorrelationID, record.OccurredAt, record.RunID, record.Ticker,
		record.SequenceNumber, record.CandleTime, record.TradingDate, record.SessionPhase,
		payload, record.Disposition,
	)

	return err
}

func insertRecommendation(ctx context.Context, tx pgx.Tx, record ledger.RecommendationRecord) error {
	envelope, err := encodeRecommendationEnvelope(&record)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, insertRecommendationSQL,
		record.RecommendationID, record.EventID, record.SourceEventID, record.RunID, record.Ticker,
		record.SequenceNumber, record.Signal, record.Confidence, record.SuggestedQuantity,
		record.DataQuality, record.Reason, envelope,
	)

	return err
}

func (s *Store) upsertState(ctx context.Context, tx pgx.Tx, record *ledger.StateRecord) error {
	data, err := s.codec.Encode(record.Strategy, record.State)
	if err != nil {
		return err
	}

	_, err = tx.Exec(ctx, upsertStateSQL,
		record.Key.RunID, record.Key.Ticker, record.Strategy, data,
		record.LastSequenceNumber, record.LastSourceEventID,
	)

	return err
}
