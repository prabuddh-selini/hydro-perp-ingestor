#!/usr/bin/env python3
import asyncio, aiohttp, asyncpg, json, logging, os, signal, hashlib, contextlib
from typing import Any, Dict, List, Optional

logging.basicConfig(level=os.getenv("LOG_LEVEL","INFO").upper(),
                    format="%(asctime)s | %(levelname)s | %(message)s")
log = logging.getLogger("ws_liqs")

API_URL = os.getenv("HYDROMANCER_API_URL", "https://api.hydromancer.xyz").rstrip("/")
WS_URL  = API_URL.replace("https://", "wss://").replace("http://","ws://") + "/ws"
API_KEY = os.getenv("HYDROMANCER_API_KEY")
DATABASE_URL = os.getenv("DATABASE_URL")
PING_SECONDS = int(os.getenv("HYDRO_WS_PING_SECONDS","30"))  # app-level keepalive assist

if not API_KEY or not DATABASE_URL:
    raise SystemExit("Missing HYDROMANCER_API_KEY or DATABASE_URL in env")

# ---------- DB helpers ----------
INSERT_RAW = """
insert into hydra.hydra_liquidations_raw(payload) values ($1::jsonb)
"""

UPSERT_LIQ = """
insert into hydra.hydra_liquidations (
  event_ts, coin, side, px, sz, usd_value, liquidated, liquidator,
  tx_hash, fill_id, event_hash
) values (
  to_timestamp($1/1000.0), $2, $3, $4, $5, $6, $7, $8, $9, $10, $11
)
on conflict (event_hash) do nothing
"""

def liq_event_key(addr: str, fill: Dict[str, Any]) -> str:
    """
    Prefer server 'hash' if present; else derive a stable hash.
    """
    h = fill.get("hash")
    if h and isinstance(h,str):
        return h
    m = hashlib.sha256()
    m.update((addr or "").encode())
    m.update(json.dumps({
        "coin": fill.get("coin"),
        "px": fill.get("px"),
        "sz": fill.get("sz"),
        "time": fill.get("time"),
        "tid": fill.get("tid"),
        "liquidation": fill.get("liquidation") or {}
    }, sort_keys=True).encode())
    return m.hexdigest()

async def handle_liq_batch(pool: asyncpg.Pool, msg: Dict[str, Any]):
    fills = msg.get("fills") or []
    if not fills:
        return

    async with pool.acquire() as con:
        async with con.transaction():
            # Store raw (auditable)
            await con.execute(INSERT_RAW, json.dumps(msg))
            # Upsert parsed rows
            records = []
            for entry in fills:
                # entry is [address, {fill...}]
                if not isinstance(entry, list) or len(entry) != 2:
                    continue
                addr, fill = entry
                if not isinstance(fill, dict):
                    continue

                event_ts = fill.get("time")  # ms
                coin = fill.get("coin")
                side = fill.get("side")
                px = float(fill.get("px")) if fill.get("px") is not None else None
                sz = float(fill.get("sz")) if fill.get("sz") is not None else None
                usd_value = None
                if px is not None and sz is not None:
                    try:
                        usd_value = px * sz
                    except Exception:
                        usd_value = None
                liquidated = (fill.get("liquidation") or {}).get("liquidatedUser")
                liquidator = None  # not always present
                tx_hash = fill.get("hash")
                fill_id = str(fill.get("tid") or "")

                ev_hash = liq_event_key(addr, fill)
                records.append((
                    event_ts, coin, side, px, sz, usd_value, liquidated, liquidator,
                    tx_hash, fill_id, ev_hash
                ))
            if records:
                await con.executemany(UPSERT_LIQ, records)
                log.info(f"Inserted {len(records)} liquidation rows")

# ---------- WebSocket client ----------
async def run_ws(pool: asyncpg.Pool):
    """
    Handshake per docs:
      1) connect
      2) send {"type":"auth","apiKey":...}
      3) wait for {"type":"connected"}
      4) send {"type":"subscribe","subscription":{"type":"liquidationFills"}}
      5) reply {"type":"pong"} to {"type":"ping"}
    """
    backoff = 1.0
    while True:
        try:
            timeout = aiohttp.ClientTimeout(total=None, sock_read=None, sock_connect=30)
            async with aiohttp.ClientSession(timeout=timeout) as s:
                async with s.ws_connect(WS_URL, heartbeat=None) as ws:
                    log.info("WS connected, sending auth")
                    await ws.send_json({"type":"auth", "apiKey": API_KEY})

                    async def keepalive():
                        while True:
                            await asyncio.sleep(PING_SECONDS)
                            try:
                                await ws.send_json({"type":"ping"})
                            except Exception:
                                return

                    ka_task = asyncio.create_task(keepalive())

                    try:
                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                data = json.loads(msg.data)
                                t = data.get("type")
                                if t == "connected":
                                    log.info("Authenticated OK; subscribing to liquidationFills")
                                    await ws.send_json({
                                        "type":"subscribe",
                                        "subscription":{"type":"liquidationFills"}
                                    })
                                elif t == "subscriptionUpdate":
                                    # optional: log at debug
                                    log.debug("subscriptionUpdate: %s", data)
                                elif t == "ping":
                                    await ws.send_json({"type":"pong"})
                                elif t == "liquidationFills":
                                    await handle_liq_batch(pool, data)
                                elif t == "error":
                                    log.warning("WS error payload: %s", data)
                                else:
                                    log.debug("WS other: %s", data)
                            elif msg.type in (aiohttp.WSMsgType.CLOSE,
                                              aiohttp.WSMsgType.CLOSING,
                                              aiohttp.WSMsgType.CLOSED):
                                log.warning("WS closed by server")
                                break
                            elif msg.type == aiohttp.WSMsgType.ERROR:
                                log.error("WS error: %s", msg)
                                break
                    except asyncio.CancelledError:
                        log.info("Cancellation requested; closing websocket…")
                        with contextlib.suppress(Exception):
                            await ws.close(code=1000, message=b"shutting down")
                        raise
                    finally:
                        ka_task.cancel()
                        with contextlib.suppress(Exception):
                            await ka_task
        except Exception as e:
            log.warning("WS reconnect in %.1fs after error: %s", backoff, e)
            await asyncio.sleep(backoff)
            backoff = min(backoff*2, 20.0)
            continue

        # normal loop close -> short delay then reconnect
        await asyncio.sleep(2.0)

async def main_async():
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5)
    try:
        await run_ws(pool)
    finally:
        with contextlib.suppress(Exception):
            await pool.close()

def main():
    try:
        asyncio.run(main_async())
    except KeyboardInterrupt:
        log.info("Shutting down…")

if __name__ == "__main__":
    main()
