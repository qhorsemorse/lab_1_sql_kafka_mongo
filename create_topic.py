#!/usr/bin/env python3
"""Helper: create the Kafka topic used by the pipeline and (optionally) reset the
consumer group so a fresh run re-reads from the beginning.

Topic creation cannot be done reliably via ``docker run apache/kafka ...`` from the
host because a container cannot reach the host's published port on localhost. The
Confluent client (librdkafka) connects from the host, so this is the correct way.

Usage:
    python3 create_topic.py [--topic products] [--partitions 1]
                            [--bootstrap localhost:9092]
                            [--reset-group] [--group products-consumer]
"""
from __future__ import annotations

import argparse
import time


def _resolve(fut_or_map, timeout: float = 10.0):
    """Resolve the result of an AdminClient call.

    create_topics / delete_consumer_groups return a {name: Future} map, while
    delete_topics returns a single Future. Handle both.
    """
    futures = fut_or_map.values() if isinstance(fut_or_map, dict) else [fut_or_map]
    for f in futures:
        f.result(timeout=timeout)


def main() -> int:
    ap = argparse.ArgumentParser(description="Create the Kafka topic for Lab 1")
    ap.add_argument("--topic", default="products")
    ap.add_argument("--partitions", type=int, default=1)
    ap.add_argument("--replication", type=int, default=1)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--reset-group", action="store_true",
                    help="delete the consumer group offsets so it re-reads from the start")
    ap.add_argument("--recreate", action="store_true",
                    help="delete then recreate the topic (empty it) and reset the group")
    ap.add_argument("--group", default="products-consumer")
    args = ap.parse_args()

    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": args.bootstrap})

    existing = admin.list_topics(timeout=10).topics
    if args.recreate:
        # Delete the consumer group offsets FIRST so the consumer has no committed
        # offset, then delete + recreate the topic so it is empty. Together this
        # guarantees the consumer starts from the topic's beginning on next run.
        try:
            _resolve(admin.delete_consumer_groups([args.group]))
            print(f"[create_topic] reset consumer group {args.group!r}")
        except Exception as e:
            print(f"[create_topic] consumer group reset (ignored): {e}")
        if args.topic in existing:
            res = admin.delete_topics([args.topic])
            _resolve(res)
            print(f"[create_topic] deleted topic {args.topic!r}")
            for _ in range(25):
                if args.topic not in admin.list_topics(timeout=5).topics:
                    break
                time.sleep(0.2)

    if args.topic in admin.list_topics(timeout=10).topics:
        print(f"[create_topic] topic {args.topic!r} already exists")
    else:
        res = admin.create_topics([NewTopic(
            args.topic,
            num_partitions=args.partitions,
            replication_factor=args.replication,
        )])
        _resolve(res)
        print(f"[create_topic] created topic {args.topic!r} "
              f"(partitions={args.partitions}, replication={args.replication})")

    if args.reset_group and not args.recreate:
        try:
            _resolve(admin.delete_consumer_groups([args.group]))
            print(f"[create_topic] reset consumer group {args.group!r}")
        except Exception as e:
            print(f"[create_topic] consumer group reset (nothing to do): {e}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
