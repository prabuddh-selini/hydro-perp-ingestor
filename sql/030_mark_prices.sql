create schema if not exists hydra;

create table if not exists hydra.hl_mark_prices (
  ts_utc       timestamptz not null,
  coin         text not null,
  mark_px      numeric,
  mid_px       numeric,
  prev_day_px  numeric,
  source       text not null default 'hyperliquid_info',
  primary key (ts_utc, coin)
);

create index if not exists idx_mp_coin_ts on hydra.hl_mark_prices (coin, ts_utc desc);