#!/usr/bin/env python3
import asyncio, aiohttp, asyncpg, os, logging, json, time
from typing import Any, Dict, List, Tuple, Optional

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO").upper(),
                    format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("mark_prices")

# Use Hyperliquid public info endpoint (no auth needed)
HL_INFO_URL   = os.getenv("HL_INFO_URL", "https://api.hyperliquid.xyz/info").rstrip("/")
DATABASE_URL  = os.getenv("DATABASE_URL")
POLL_SECONDS  = int(os.getenv("HL_MPOLL_SECONDS", "5"))

if not DATABASE_URL:
    raise SystemExit("DATABASE_URL missing")

SQL_CREATE = """
create schema if not exists hydra;

create table if not exists hydra.hydra_mark_prices (
  ts_utc        timestamptz not null default now(),
  market        text        not null,
  mark_px       numeric,
  mid_px        numeric,
  oracle_px     numeric,
  open_interest numeric,
  funding       numeric,
  day_ntl_vlm   numeric,
  premium       numeric
);

create index if not exists idx_hmp_time on hydra.hydra_mark_prices (ts_utc desc);
create index if not exists idx_hmp_market_time on hydra.hydra_mark_prices (market, ts_utc desc);
"""

SQL_INSERT = """
insert into hydra.hydra_mark_prices
  (ts_utc, market, mark_px, mid_px, oracle_px, open_interest, funding, day_ntl_vlm, premium)
values
  (now(), $1, $2, $3, $4, $5, $6, $7, $8)
"""

async def fetch_meta_and_ctxs(session: aiohttp.ClientSession) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Calls POST /info with {"type":"metaAndAssetCtxs"}.
    Returns (universe_list, ctxs_list).
    """
    body = {"type": "metaAndAssetCtxs"}
    async with session.post(HL_INFO_URL, json=body, headers={"Content-Type": "application/json"}) as r:
        if r.status != 200:
            txt = await r.text()
            raise RuntimeError(f"HTTP {r.status}: {txt[:200]}")
        data = await r.json()

    # Hyperliquid returns: [ {universe: [...]}, [ctx0, ctx1, ...] ]
    if not isinstance(data, list) or len(data) < 2:
        raise RuntimeError(f"Unexpected metaAndAssetCtxs shape: {type(data)}")

    meta_obj = data[0] or {}
    universe = meta_obj.get("universe", [])
    ctxs = data[1] or []

    if not isinstance(universe, list) or not isinstance(ctxs, list):
        raise RuntimeError("metaAndAssetCtxs: universe/ctxs not lists")

    # universe and ctxs are aligned by index
    return universe, ctxs

def to_float(x: Optional[str]) -> Optional[float]:
    try:
        return float(x) if x is not None else None
    except Exception:
        return None

async def write_rows(pool: asyncpg.Pool, rows: List[Tuple]):
    if not rows:
        return
    async with pool.acquire() as con:
        await con.executemany(SQL_INSERT, rows)

async def ensure_schema(pool: asyncpg.Pool):
    async with pool.acquire() as con:
        await con.execute(SQL_CREATE)

async def poll_loop():
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session, \
               asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5) as pool:
        await ensure_schema(pool)

        while True:
            t0 = time.time()
            try:
                universe, ctxs = await fetch_meta_and_ctxs(session)
                n = min(len(universe), len(ctxs))
                rows: List[Tuple] = []

                for i in range(n):
                    name = universe[i].get("name")
                    c = ctxs[i]
                    rows.append((
                        name,
                        to_float(c.get("markPx")),
                        to_float(c.get("midPx")),
                        to_float(c.get("oraclePx")),
                        to_float(c.get("openInterest")),
                        to_float(c.get("funding")),
                        to_float(c.get("dayNtlVlm")),
                        to_float(c.get("premium")),
                    ))

                await write_rows(pool, rows)
                log.info(f"Inserted {len(rows)} mark-price rows")

            except Exception as e:
                log.warning(f"poll error: {e}")

            # pacing / rate limit friendly
            dt = time.time() - t0
            await asyncio.sleep(max(1.0, POLL_SECONDS - dt))

def main():
    try:
        asyncio.run(poll_loop())
    except KeyboardInterrupt:
        log.info("Shutting down…")

if __name__ == "__main__":
    main()
