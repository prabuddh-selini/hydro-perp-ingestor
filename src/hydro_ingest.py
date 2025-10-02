#!/usr/bin/env python3
"""
Hydromancer perpSnapshot -> Postgres ingestor (production-friendly)

Features:
- Metadata-first polling (5–10s), compares snapshot_id
- Batched market fetches with bounded concurrency (Semaphore)
- Handles multi-zstd and single-market msgpack(+zstd)
- Retries with exponential backoff + jitter; 404 treated as "no snapshot yet"
- Durable last-snapshot cache on disk
- Idempotent Postgres UPSERT keyed by (snapshot_id, market, address)
- Stores snapshot_ts (timestamptz) for partitioning/time queries
"""

import asyncio
import aiohttp
import asyncpg
import json
import logging
import os
import random
import struct
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

import msgpack
import zstandard
from dotenv import load_dotenv

load_dotenv()

# --------------------------
# Config (env-driven)
# --------------------------
API_URL = os.getenv("HYDROMANCER_API_URL", "https://api.hydromancer.xyz")
API_KEY = os.getenv("HYDROMANCER_API_KEY")  # required

DATABASE_URL = os.getenv("DATABASE_URL")  # e.g. postgres://user:pass@host:5432/db

# CSV list of market symbols (recommended); falls back to BTC,ETH if empty
MARKETS_CSV = os.getenv("HYDRO_MARKETS_CSV", "BTC,ETH")
BATCH_SIZE = int(os.getenv("HYDRO_BATCH_SIZE", "40"))            # 25-50 is good
MAX_CONCURRENCY = int(os.getenv("HYDRO_MAX_CONCURRENCY", "4"))   # 4-8 is good
POLL_SECONDS = int(os.getenv("HYDRO_POLL_SECONDS", "6"))         # 5–10s
STATE_FILE = os.getenv("HYDRO_STATE_FILE", "perp_state.json")    # durable last snapshot

# Prefer 'market_ids' by default; fallback to 'market_names' if needed
PREFERRED_PARAM = os.getenv("HYDRO_MARKET_PARAM", "market_ids")  # or 'market_names'

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("hydro_ingest")

if not API_KEY:
    log.error("HYDROMANCER_API_KEY missing")
    sys.exit(1)

if not DATABASE_URL:
    log.error("DATABASE_URL missing")
    sys.exit(1)

# --------------------------
# Helpers
# --------------------------
def jitter(base: float = 0.5) -> float:
    """small random jitter to avoid thundering herd"""
    return base * (0.5 + random.random())

def hex_to_bytes(addr: str) -> bytes:
    """Convert 0x-prefixed hex to bytes safely."""
    if not isinstance(addr, str):
        addr = str(addr)
    addr = addr.lower()
    if addr.startswith("0x"):
        addr = addr[2:]
    return bytes.fromhex(addr)

def save_state(snapshot_id: Optional[str], timestamp: Optional[str]) -> None:
    state = {"snapshot_id": snapshot_id, "timestamp": timestamp}
    Path(STATE_FILE).parent.mkdir(parents=True, exist_ok=True)
    with open(STATE_FILE, "w") as f:
        json.dump(state, f)

def load_state() -> Tuple[Optional[str], Optional[str]]:
    p = Path(STATE_FILE)
    if not p.exists():
        return None, None
    try:
        s = json.loads(p.read_text())
        return s.get("snapshot_id"), s.get("timestamp")
    except Exception:
        return None, None

# --------------------------
# HTTP Client
# --------------------------
class HydroClient:
    def __init__(self, api_url: str, api_key: str, session: aiohttp.ClientSession):
        self.api_url = api_url.rstrip("/")
        self.api_key = api_key
        self.session = session

    def _headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    async def _post_with_retries(self, path: str, json_body: Dict[str, Any],
                                 ok_statuses=(200,), max_retries=5) -> aiohttp.ClientResponse:
        """POST with backoff+jitter. 404 is allowed (returned immediately)."""
        url = f"{self.api_url}{path}"
        backoff = 0.6
        for attempt in range(1, max_retries + 1):
            try:
                resp = await self.session.post(url, json=json_body, headers=self._headers())
                if resp.status in ok_statuses or resp.status == 404:
                    return resp
                # 429/5xx -> retry
                if resp.status in (429, 500, 502, 503, 504):
                    text = await resp.text()
                    log.warning(f"HTTP {resp.status} on {path} (attempt {attempt}): {text[:200]}")
                    await asyncio.sleep(backoff + jitter(0.4))
                    backoff = min(backoff * 2, 8.0)
                    continue
                # Other non-ok status: raise
                text = await resp.text()
                raise RuntimeError(f"HTTP {resp.status}: {text[:300]}")
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                log.warning(f"Network error {e} on {path} (attempt {attempt})")
                await asyncio.sleep(backoff + jitter(0.4))
                backoff = min(backoff * 2, 8.0)
        raise RuntimeError(f"Failed POST {path} after {max_retries} attempts")

    async def fetch_metadata(self) -> Optional[Dict[str, Any]]:
        """
        Returns metadata dict with snapshot_id and/or timestamp.
        404 -> None (no snapshot yet)
        """
        resp = await self._post_with_retries("/info", {"type": "perpSnapshotTimestamp"})
        if resp.status == 404:
            await resp.release()
            log.info("Metadata: 404 (no snapshots yet)")
            return None
        if resp.status != 200:
            text = await resp.text()
            raise RuntimeError(f"Metadata bad status {resp.status}: {text[:200]}")
        data = await resp.json()
        return data

    async def fetch_snapshots_raw(self, markets: List[str]) -> Tuple[bytes, Dict[str, str]]:
        """
        Fetch a batch of markets. Prefer 'market_ids'; fallback to 'market_names' if 400.
        Returns raw bytes + headers
        """
        body_key = PREFERRED_PARAM if PREFERRED_PARAM in ("market_ids", "market_names") else "market_ids"
        body = {"type": "perpSnapshots", body_key: markets}

        resp = await self._post_with_retries("/info", body)
        if resp.status == 400 and body_key == "market_ids":
            # retry with market_names
            text = await resp.text()
            log.warning(f"400 using market_ids; retrying with market_names. Body: {text[:200]}")
            await resp.release()
            resp = await self._post_with_retries("/info", {"type": "perpSnapshots", "market_names": markets})

        if resp.status != 200:
            text = await resp.text()
            raise RuntimeError(f"Snapshots bad status {resp.status}: {text[:200]}")

        headers = dict(resp.headers)
        data = await resp.read()
        await resp.release()
        return data, headers

# --------------------------
# Parsing
# --------------------------
def decompress_zstd(data: bytes) -> bytes:
    dctx = zstandard.ZstdDecompressor()
    return dctx.decompress(data)

def parse_market_payload(obj: Union[List, Dict[str, Any]]) -> Tuple[str, str, List[Any], List[str]]:
    """
    Returns (identifier, market, positions, addresses)
    Positions are list of 8-field tuples. Addresses are list of hex strings.
    """
    if isinstance(obj, list) and len(obj) >= 4:
        identifier, market, positions, addresses = obj[:4]
        return identifier, market, positions or [], addresses or []
    if isinstance(obj, dict) and "i" in obj and "m" in obj:
        return obj["i"], obj["m"], obj.get("p", []) or [], obj.get("a", []) or []
    raise ValueError(f"Unknown market payload format: {type(obj)}")

def parse_multi_zstd(binary_data: bytes) -> Dict[str, Dict[str, Any]]:
    """Parse multi-zstd container into {market: {identifier, positions, addresses}}"""
    offset = 0
    if len(binary_data) < 4:
        raise ValueError("Invalid multi-zstd: missing count")
    count = struct.unpack("<I", binary_data[offset:offset+4])[0]
    offset += 4

    markets: Dict[str, Dict[str, Any]] = {}
    for i in range(count):
        if len(binary_data) < offset + 4:
            raise ValueError(f"Invalid multi-zstd: missing length for chunk {i}")
        length = struct.unpack("<I", binary_data[offset:offset+4])[0]
        offset += 4
        if len(binary_data) < offset + length:
            raise ValueError(f"Invalid multi-zstd: truncated chunk {i}")
        zstd_blob = binary_data[offset:offset+length]
        offset += length

        try:
            decompressed = decompress_zstd(zstd_blob)
            obj = msgpack.unpackb(decompressed, raw=False)
            ident, market, positions, addresses = parse_market_payload(obj)
            markets[market] = {
                "identifier": ident,
                "positions": positions,
                "addresses": addresses,
            }
        except Exception as e:
            log.error(f"Chunk {i} parse error: {e}")
            continue

    return markets

def parse_single_market(binary_data: bytes, headers: Dict[str, str]) -> Dict[str, Dict[str, Any]]:
    """Parse single-market msgpack (+ optional zstd)"""
    content_encoding = headers.get("content-encoding", "")
    if content_encoding.lower() == "zstd":
        binary_data = decompress_zstd(binary_data)
    obj = msgpack.unpackb(binary_data, raw=False)
    ident, market, positions, addresses = parse_market_payload(obj)
    return {market: {"identifier": ident, "positions": positions, "addresses": addresses}}

def normalize_for_db(snapshot_id: str,
                     snapshot_ts: float,
                     markets: Dict[str, Dict[str, Any]]) -> List[Tuple]:
    """
    Turn parsed markets into rows:
    (snapshot_id, snapshot_ts, market, address_bytea, size, notional, funding, entry, lev_flag, lev_mult, liq, acct)
    Enforces length-safety and logs mismatches.
    """
    rows: List[Tuple] = []
    ts_dt = datetime.fromtimestamp(snapshot_ts, tz=timezone.utc)

    for market, data in markets.items():
        ident = data.get("identifier") or snapshot_id  # usually same
        positions = data.get("positions") or []
        addresses = data.get("addresses") or []
        n = min(len(positions), len(addresses))
        if len(positions) != len(addresses):
            log.warning(f"{market}: positions {len(positions)} != addresses {len(addresses)}; using n={n}")

        for i in range(n):
            pos = positions[i]
            addr = addresses[i]
            if not isinstance(pos, (list, tuple)) or len(pos) < 8:
                continue
            try:
                size, notion, fund, entry, lev_flag, lev_mult, liq, acct = pos[:8]
                rows.append((
                    ident, ts_dt, market, hex_to_bytes(addr),
                    float(size) if size is not None else None,
                    float(notion) if notion is not None else None,
                    float(fund) if fund is not None else None,
                    float(entry) if entry is not None else None,
                    int(lev_flag) if lev_flag is not None else None,
                    float(lev_mult) if lev_mult is not None else None,
                    float(liq) if liq is not None else None,
                    float(acct) if acct is not None else None,
                ))
            except Exception as e:
                log.warning(f"{market}: row {i} parse err: {e}")
                continue
    return rows

# --------------------------
# Postgres
# --------------------------
DDL = """
-- Run once to prepare tables
create table if not exists hydra_snapshots (
  snapshot_id text primary key,
  ts_utc      timestamptz,
  raw         jsonb
);

create table if not exists hydra_positions (
  snapshot_id         text not null,
  snapshot_ts         timestamptz not null,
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
create index if not exists idx_hp_address on hydra_positions (address);
-- BRIN index helps large, append-only scans on time
create index if not exists idx_hp_snapshot_ts on hydra_positions using brin (snapshot_ts);
"""

UPSERT_SQL = """
insert into hydra_positions (
  snapshot_id, snapshot_ts, market, address,
  size, notional_size, funding_pnl, entry_price,
  leverage_type_flag, leverage_multiplier, liquidation_price, account_value
) values (
  $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12
)
on conflict (snapshot_id, market, address) do update set
  size=excluded.size,
  notional_size=excluded.notional_size,
  funding_pnl=excluded.funding_pnl,
  entry_price=excluded.entry_price,
  leverage_type_flag=excluded.leverage_type_flag,
  leverage_multiplier=excluded.leverage_multiplier,
  liquidation_price=excluded.liquidation_price,
  account_value=excluded.account_value
"""

INSERT_SNAPSHOT_SQL = """
insert into hydra_snapshots (snapshot_id, ts_utc, raw)
values ($1, to_timestamp($2), $3)
on conflict (snapshot_id) do nothing
"""

class Pg:
    def __init__(self, dsn: str):
        self.dsn = dsn
        self.pool: Optional[asyncpg.pool.Pool] = None

    async def init(self):
        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=5)
        async with self.pool.acquire() as con:
            await con.execute(DDL)

    async def upsert_positions(self, rows: List[Tuple]):
        if not rows:
            return
        async with self.pool.acquire() as con:
            # chunk to keep statements small
            CHUNK = 5000
            for i in range(0, len(rows), CHUNK):
                batch = rows[i:i+CHUNK]
                await con.executemany(UPSERT_SQL, batch)

    async def insert_snapshot(self, snapshot_id: str, timestamp: Optional[float], raw: Optional[Dict[str, Any]]):
        async with self.pool.acquire() as con:
            await con.execute(INSERT_SNAPSHOT_SQL, snapshot_id, timestamp or 0, json.dumps(raw or {}))

# --------------------------
# Orchestration
# --------------------------
async def fetch_and_parse_batch(client: HydroClient, markets: List[str]) -> Dict[str, Dict[str, Any]]:
    raw, headers = await client.fetch_snapshots_raw(markets)
    fmt = headers.get("x-payload-format", "").lower()
    log.info(f"Batch {len(markets)} markets | bytes={len(raw)} | format={fmt or 'unknown'}")
    if fmt == "multi-zstd":
        return parse_multi_zstd(raw)
    # fall back to single-market path
    return parse_single_market(raw, headers)

async def ingest_cycle(client: HydroClient, pg: Pg,
                       all_markets: List[str],
                       last_snapshot_id: Optional[str]) -> Optional[str]:
    # 1) Metadata
    meta = await client.fetch_metadata()
    if not meta:
        return last_snapshot_id  # nothing yet

    new_sid = meta.get("snapshot_id") or str(meta.get("timestamp"))
    if not new_sid:
        log.warning(f"Metadata missing snapshot id; meta={meta}")
        return last_snapshot_id

    # 2) Compare
    if new_sid == last_snapshot_id:
        log.info(f"No change (snapshot_id={new_sid})")
        return last_snapshot_id

    log.info(f"New snapshot detected: {last_snapshot_id} -> {new_sid}")

    # 3) Batched fetch with bounded concurrency
    sem = asyncio.Semaphore(MAX_CONCURRENCY)
    batches = [all_markets[i:i+BATCH_SIZE] for i in range(0, len(all_markets), BATCH_SIZE)]
    results: Dict[str, Dict[str, Any]] = {}

    async def worker(batch: List[str]):
        async with sem:
            try:
                part = await fetch_and_parse_batch(client, batch)
                results.update(part)
            except Exception as e:
                log.error(f"Batch {batch[:3]}... fetch error: {e}")

    await asyncio.gather(*(worker(b) for b in batches))

    # 4) Normalize and UPSERT
    snap_ts = float(meta.get("timestamp") or 0)
    rows = normalize_for_db(new_sid, snap_ts, results)
    log.info(f"Upserting {len(rows)} position rows across {len(results)} markets")
    await pg.upsert_positions(rows)
    await pg.insert_snapshot(new_sid, meta.get("timestamp"), meta)

    # 5) Persist durable state
    save_state(new_sid, meta.get("timestamp"))
    return new_sid

async def main():
    # markets list
    markets = [m.strip() for m in MARKETS_CSV.split(",") if m.strip()]
    if not markets:
        markets = ["BTC", "ETH"]
        log.warning("HYDRO_MARKETS_CSV empty; defaulting to BTC,ETH")

    # init Postgres
    pg = Pg(DATABASE_URL)
    await pg.init()

    # load durable state
    last_sid, _last_ts = load_state()
    if last_sid:
        log.info(f"Loaded state snapshot_id={last_sid}")

    timeout = aiohttp.ClientTimeout(total=60)
    conn = aiohttp.TCPConnector(limit=64, ssl=False)

    async with aiohttp.ClientSession(timeout=timeout, connector=conn) as session:
        client = HydroClient(API_URL, API_KEY, session)
        while True:
            try:
                last_sid = await ingest_cycle(client, pg, markets, last_sid)
            except Exception as e:
                log.error(f"Ingest cycle error: {e}")
            await asyncio.sleep(POLL_SECONDS + jitter(0.8))

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("Shutting down...")
