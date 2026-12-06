#!/usr/bin/env python3
"""Producer: reads new/changed rows from PostgreSQL and publishes them to Kafka.

Pipeline piece:  SQL (PostgreSQL) --producer--> Kafka topic

Change detection uses a *watermark* (last processed ``updated_at`` / ``deleted_at``):
the Producer queries ``WHERE updated_at > last_processed_time`` (plus any recorded
deletes in ``product_deletes``) every poll cycle. The watermark is persisted to
disk only after Kafka confirms delivery so it survives restarts without losing rows.
"""
from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
import signal
import time
import traceback

import psycopg2
from confluent_kafka import Producer

from common.model import Entry

DEFAULT_DB = ("host=localhost port=5433 dbname=shopdb user=postgres password=postgres")
DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_TOPIC = "products"
DEFAULT_INTERVAL_MS = 2000
DEFAULT_WATERMARK = "2000-01-01T00:00:00Z"
DEFAULT_WATERMARK_PATH = "producer_state/last.txt"

_running = True


def _on_signal(signum, frame):
    """Flip the flag; the poll loop exits within one interval."""
    global _running
    _running = False


def _is_valid_timestamp(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def read_watermark(path: str) -> str:
    try:
        with open(path) as f:
            line = f.read().strip()
        if not line:
            return DEFAULT_WATERMARK
        if not _is_valid_timestamp(line):
            print(f"[producer] WARNING: invalid watermark {line!r} in {path}; "
                  f"resetting to {DEFAULT_WATERMARK}", flush=True)
            return DEFAULT_WATERMARK
        return line
    except FileNotFoundError:
        return DEFAULT_WATERMARK


def write_watermark(path: str, value: str) -> None:
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(value + "\n")
    os.replace(tmp, path)


def poll_once(conn, producer: Producer, topic: str, watermark: str):
    """Read rows changed/deleted after ``watermark`` and publish them.

    Returns ``(count, new_wm)``. Watermark advances only after Kafka confirms
    delivery of every message in the batch.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, name, price, updated_at FROM products "
            "WHERE updated_at > %s ORDER BY updated_at, id;",
            (watermark,),
        )
        upsert_rows = cur.fetchall()

        delete_rows = []
        cur.execute("SELECT to_regclass('public.product_deletes');")
        if cur.fetchone()[0] is not None:
            cur.execute(
                "SELECT id, deleted_at FROM product_deletes "
                "WHERE deleted_at > %s ORDER BY deleted_at, seq;",
                (watermark,),
            )
            delete_rows = cur.fetchall()

    # Merge upserts and deletes chronologically; on an exact timestamp tie,
    # process deletes before upserts so a fresh INSERT wins.
    events = []
    for pid, name, price, updated_at in upsert_rows:
        events.append((updated_at, 1, "upsert", (pid, name, price, updated_at)))
    for pid, deleted_at in delete_rows:
        events.append((deleted_at, 0, "delete", (pid, deleted_at)))
    events.sort(key=lambda item: (item[0], item[1]))

    if not events:
        return 0, watermark

    delivery_errors = []

    def _on_delivery(err, msg):
        if err is not None:
            delivery_errors.append(str(err))

    produced = 0
    new_watermark = watermark
    for ts, _, kind, data in events:
        if kind == "upsert":
            pid, name, price, updated_at = data
            e = Entry(
                id=int(pid or 0),
                name=name if name is not None else "",
                price=float(price) if price is not None else 0.0,
                updated_at=str(updated_at),
            )
            payload = json.dumps(e.to_json())
            key = str(e.id)
        else:
            pid, deleted_at = data
            key = str(int(pid or 0))
            payload = json.dumps({
                "id": int(pid or 0),
                "op": "delete",
                "updatedAt": str(deleted_at),
            })

        producer.produce(topic, key=key, value=payload, on_delivery=_on_delivery)
        new_watermark = str(ts)
        produced += 1
        print(f"[producer] -> {key!r} = {payload}", flush=True)

    remaining = producer.flush(5)
    if remaining > 0 or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery incomplete (remaining={remaining}, errors={delivery_errors})"
        )

    # Persist watermark only after Kafka confirms delivery of every event.
    write_watermark(WATERMARK_PATH, new_watermark)
    return produced, new_watermark


def main():
    ap = argparse.ArgumentParser(description="PostgreSQL -> Kafka producer for Lab 1")
    ap.add_argument("db_conn", default=DEFAULT_DB, nargs="?", help="psycopg2 DSN")
    ap.add_argument("bootstrap", default=DEFAULT_BOOTSTRAP, nargs="?")
    ap.add_argument("topic", default=DEFAULT_TOPIC, nargs="?")
    ap.add_argument("interval_ms", type=int, default=DEFAULT_INTERVAL_MS, nargs="?")
    ap.add_argument("--state", default=DEFAULT_WATERMARK_PATH, help="watermark state file")
    args = ap.parse_args()

    global WATERMARK_PATH
    WATERMARK_PATH = args.state

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    producer = Producer({"bootstrap.servers": args.bootstrap})
    print(f"[producer] connected to Kafka at {args.bootstrap}, "
          f"topic={args.topic!r}, interval={args.interval_ms}ms", flush=True)

    watermark = read_watermark(WATERMARK_PATH)
    print(f"[producer] watermark={watermark}", flush=True)

    produced_total = 0
    while _running:
        conn = None
        try:
            conn = psycopg2.connect(args.db_conn, connect_timeout=5)
        except psycopg2.OperationalError as e:
            print(f"[producer] cannot connect to Postgres ({e}); retrying...", flush=True)
            time.sleep(args.interval_ms / 1000)
            continue

        try:
            produced, watermark = poll_once(conn, producer, args.topic, watermark)
            produced_total += produced
        except Exception:
            print("[producer] error polling Postgres / publishing to Kafka:", flush=True)
            traceback.print_exc()
        finally:
            conn.close()

        if _running:
            time.sleep(args.interval_ms / 1000)

    producer.flush(5)
    print(f"[producer] shutting down, produced {produced_total} messages", flush=True)
    producer.close()


if __name__ == "__main__":
    main()
