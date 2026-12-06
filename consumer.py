#!/usr/bin/env python3
"""Consumer: subscribes to the Kafka topic, deserializes each message and
upserts (or deletes) it in the destination store (MongoDB by default).

Pipeline piece:  Kafka topic --consumer--> MongoDB

The store upserts keyed by the stable ``id`` (insert-if-new / update-if-exists),
so the pipeline has no uncontrolled duplicates even though Kafka delivers messages
at-least-once. Offsets are committed only after the store write succeeds.
"""
from __future__ import annotations

import argparse
import json
import signal
import time

from confluent_kafka import Consumer

from common.model import Entry
from store import make_store

DEFAULT_BOOTSTRAP = "localhost:9092"
DEFAULT_TOPIC = "products"
DEFAULT_GROUP = "products-consumer"
DEFAULT_STORE = "mongo"
DEFAULT_STORE_PATH = "mongodb://localhost:27017"

_running = True


def _on_signal(signum, frame):
    # Just flip the flag; the poll loop below exits within one poll interval.
    global _running
    _running = False


def _apply_with_retry(fn, label: str) -> bool:
    """Execute a store mutation, retrying while running if the backend is down."""
    while _running:
        try:
            fn()
            return True
        except Exception as e:
            print(f"[consumer] store error during {label} ({e}); retrying in 2s...",
                  flush=True)
            time.sleep(2.0)
    return False


def main():
    ap = argparse.ArgumentParser(description="Kafka -> MongoDB consumer for Lab 1")
    ap.add_argument("bootstrap", default=DEFAULT_BOOTSTRAP, nargs="?")
    ap.add_argument("topic", default=DEFAULT_TOPIC, nargs="?")
    ap.add_argument("group", default=DEFAULT_GROUP, nargs="?")
    ap.add_argument("store", default=DEFAULT_STORE, nargs="?")
    ap.add_argument("store_path", default=DEFAULT_STORE_PATH, nargs="?")
    args = ap.parse_args()

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    store = make_store(args.store, args.store_path)
    while _running:
        try:
            initial_docs = store.count()
            print(f"[consumer] store={store.name()} (docs={initial_docs})", flush=True)
            break
        except Exception as e:
            print(f"[consumer] cannot reach store {store.name()} ({e}); retrying in 2s...",
                  flush=True)
            time.sleep(2.0)

    if not _running:
        store.close()
        return

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "enable.auto.commit": False,
        # Read from the start of the topic when there is no committed offset yet
        # (e.g. a freshly recreated topic), so the seed rows are consumed on the
        # first run.
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([args.topic])
    print(f"[consumer] connected to Kafka at {args.bootstrap}, "
          f"group={args.group}, topic={args.topic!r}", flush=True)

    processed = 0
    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[consumer] kafka error: {msg.error()}", flush=True)
                continue

            payload = msg.value()
            if payload is None:
                # Kafka tombstone with null value -> delete by key if numeric.
                key_raw = msg.key()
                key_s = key_raw.decode() if isinstance(key_raw, (bytes, bytearray)) else str(key_raw or "")
                if key_s.isdigit():
                    del_id = int(key_s)
                    if not _apply_with_retry(lambda: store.delete(del_id), f"delete id={del_id}"):
                        break
                    consumer.commit(message=msg, asynchronous=False)
                    processed += 1
                    print(f"[consumer] delete id={del_id} ({store.name()}) "
                          f"docs={store.count()} processed={processed} [{key_s}]", flush=True)
                continue

            payload = payload.decode() if isinstance(payload, (bytes, bytearray)) else str(payload)
            key = msg.key()
            key = key.decode() if isinstance(key, (bytes, bytearray)) else str(key)

            try:
                data = json.loads(payload)
                if not isinstance(data, dict):
                    raise TypeError("expected JSON object")
            except (json.JSONDecodeError, TypeError):
                print(f"[consumer] invalid JSON payload: {payload!r}", flush=True)
                consumer.commit(message=msg, asynchronous=False)
                continue

            if data.get("op") == "delete":
                del_id = int(data.get("id", 0) or 0)
                if not _apply_with_retry(lambda: store.delete(del_id), f"delete id={del_id}"):
                    break
                consumer.commit(message=msg, asynchronous=False)
                processed += 1
                print(f"[consumer] delete id={del_id} ({store.name()}) "
                      f"docs={store.count()} processed={processed} [{key}]", flush=True)
                continue

            try:
                e = Entry.from_json(data)
            except (TypeError, ValueError):
                print(f"[consumer] invalid Entry payload: {payload!r}", flush=True)
                consumer.commit(message=msg, asynchronous=False)
                continue

            if not _apply_with_retry(lambda: store.upsert(e), f"upsert id={e.id}"):
                break
            consumer.commit(message=msg, asynchronous=False)
            processed += 1
            print(f"[consumer] upsert id={e.id} ({store.name()}) "
                  f"docs={store.count()} processed={processed} [{key}]", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        print(f"[consumer] shutting down, processed {processed} messages", flush=True)
        consumer.close()
        store.close()


if __name__ == "__main__":
    main()
