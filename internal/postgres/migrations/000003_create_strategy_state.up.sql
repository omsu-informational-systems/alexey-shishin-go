create table strategy_state (
    run_id text not null,
    ticker text not null,
    strategy text not null,
    state jsonb not null,
    last_sequence_number bigint not null,
    last_source_event_id text not null references candles (source_event_id),
    updated_at timestamptz not null default now(),
    primary key (run_id, ticker)
);
