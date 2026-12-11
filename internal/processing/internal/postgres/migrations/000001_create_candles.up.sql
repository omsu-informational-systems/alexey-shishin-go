create table candles (
    source_event_id text primary key,
    correlation_id text not null,
    occurred_at timestamptz not null,
    run_id text not null,
    ticker text not null,
    sequence_number bigint not null,
    candle_time timestamptz not null,
    trading_date text not null,
    session_phase text not null,
    payload jsonb not null,
    disposition text not null check (disposition in ('DECIDED', 'OBSERVED')),
    processed_at timestamptz not null default now()
);

create index candles_series_time_idx on candles (run_id, ticker, candle_time);
