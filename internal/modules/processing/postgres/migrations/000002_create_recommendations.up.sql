create table recommendations (
    recommendation_id text primary key,
    event_id text not null unique,
    source_event_id text not null unique references candles (source_event_id),
    run_id text not null,
    ticker text not null,
    sequence_number bigint not null,
    signal text not null check (signal in ('BUY', 'SELL', 'HOLD')),
    confidence double precision not null,
    suggested_quantity integer not null,
    data_quality text not null,
    reason text not null,
    envelope jsonb not null,
    created_at timestamptz not null default now(),
    published_at timestamptz
);
