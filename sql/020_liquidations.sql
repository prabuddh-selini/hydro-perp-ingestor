create schema if not exists hydra;

create table if not exists hydra.hydra_liquidations_raw (
  id          bigserial primary key,
  received_at timestamptz not null default now(),
  payload     jsonb not null
);

create table if not exists hydra.hydra_liquidations (
  id           bigserial primary key,
  event_ts     timestamptz not null,
  coin         text not null,
  side         text,                   -- 'long'/'short' (best-effort)
  px           numeric,
  sz           numeric,
  usd_value    numeric,
  liquidated   text,
  liquidator   text,
  tx_hash      text,
  fill_id      text,
  event_hash   text not null unique,   -- sha1(payload) de-dup
  inserted_at  timestamptz not null default now()
);

create index if not exists idx_liqs_ts on hydra.hydra_liquidations (event_ts desc);
create index if not exists idx_liqs_coin_ts on hydra.hydra_liquidations (coin, event_ts desc);
