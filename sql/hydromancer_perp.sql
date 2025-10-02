create table if not exists hydra_snapshots (
  snapshot_id text primary key,
  ts_utc      timestamptz,
  raw         jsonb
);

create table if not exists hydra_positions (
  snapshot_id         text not null,
  snapshot_ts         timestamptz not null,   -- <— NEW: metadata timestamp for this snapshot
  market              text not null,
  address             bytea not null,
  size                numeric,
  notional_size       numeric,
  funding_pnl         numeric,
  entry_price         numeric,
  leverage_type_flag  int,
  leverage_multiplier numeric,
  liquidation_price   numeric,
  account_value       numeric,
  ingested_at         timestamptz not null default now(),
  primary key (snapshot_id, market, address)
);

create index if not exists idx_hp_market_snapshot on hydra_positions (market, snapshot_id);
-- BRIN is efficient for large, append-only time-series scans:
create index if not exists idx_hp_snapshot_ts on hydra_positions using brin (snapshot_ts);
create index if not exists idx_hp_address on hydra_positions (address);
