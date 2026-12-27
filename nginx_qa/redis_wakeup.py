"""Optional Redis Streams wakeup transport; PostgreSQL owns every task and ACK.

Outbox is coalesced (at most one row per queue), not a second task database.
A duplicate/lost notification is harmless because consumers always poll SQL.
"""
import asyncio
import logging
import os
import time

from .runtime_sqlite import QUEUE_NAMES

URL_ENV = "NGINX_QA_REDIS_URL"
logger = logging.getLogger(__name__)


def install_outbox(con):
    con.execute("CREATE SEQUENCE runtime_wake_generation")
    con.execute("""CREATE TABLE runtime_wake_outbox(
        queue TEXT PRIMARY KEY, generation BIGINT NOT NULL)""")
    con.execute("""CREATE FUNCTION signal_runtime_queue() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          INSERT INTO runtime_wake_outbox VALUES(NEW.queue,nextval('runtime_wake_generation'))
          ON CONFLICT(queue) DO UPDATE SET generation=excluded.generation;
          RETURN NEW;
        END; $$""")
    # Invoke only on enqueue. Lease expiry and deferred NACK use SQL fallback.
    con.execute("""CREATE TRIGGER runtime_queue_signal AFTER INSERT ON runtime_queue_items
        FOR EACH ROW EXECUTE FUNCTION signal_runtime_queue()""")


def stream_key(store, queue):
    if queue not in QUEUE_NAMES:
        raise ValueError("unknown queue")
    return f"nginx-qa:{store.authority_id}:wake:{queue}"


def client(url):
    import redis
    return redis.Redis.from_url(url, decode_responses=True, socket_connect_timeout=0.5,
                                socket_timeout=2, retry_on_timeout=False)


def relay_once(store, redis):
    # Never hold a database write/row lock while making a network call.
    with store.transaction() as con:
        pending = con.execute("SELECT queue,generation FROM runtime_wake_outbox ORDER BY queue").fetchall()
    for queue, generation in pending:
        redis.xadd(stream_key(store, queue), {"generation": str(generation)},
                   maxlen=256, approximate=False)
        # Compare generation to avoid deleting a newer concurrent signal.
        with store.transaction(write=True) as con:
            con.execute("DELETE FROM runtime_wake_outbox WHERE queue=? AND generation=?", (queue, generation))
    return len(pending)


async def relay_loop(store, url):
    r = client(url)
    try:
        while True:
            try:
                await asyncio.to_thread(relay_once, store, r)
            except asyncio.CancelledError:
                raise
            except Exception:
                # Do not log credentials or network error texts.
                logger.warning("Redis queue signaling unavailable; PostgreSQL remains authoritative")
                await asyncio.sleep(2)
            await asyncio.sleep(0.1)
    finally:
        await asyncio.to_thread(r.close)


def wait_hint_sync(store, queue, url, seconds):
    # Bounded wait; polling is mandatory for expiry, misses and Redis outages.
    seconds = min(1.0, max(0.0, seconds))
    if not seconds:
        return
    start = time.monotonic()
    r = None
    try:
        r = client(url)
        r.xread({stream_key(store, queue): "$"}, count=1, block=max(1, int(seconds * 1000)))
    except Exception:
        time.sleep(max(0, seconds - (time.monotonic() - start)))
    finally:
        if r is not None:
            r.close()
