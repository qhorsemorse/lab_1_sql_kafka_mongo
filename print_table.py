#!/usr/bin/env python3
"""Utility: print the contents of the MongoDB destination collection.

Usage:
    .venv/bin/python3 print_table.py                 # all documents
    .venv/bin/python3 print_table.py --id 99         # just one document
    .venv/bin/python3 print_table.py --count-only    # only the total count

Reads from shopdb.products (the same collection the Consumer writes to).
"""
from __future__ import annotations

import argparse
import json


def main() -> int:
    ap = argparse.ArgumentParser(description="Print the MongoDB products collection")
    ap.add_argument("--id", type=int, default=None, help="filter to a single document by id")
    ap.add_argument("--count-only", action="store_true", help="only print the total count")
    args = ap.parse_args()

    from store import make_store

    store = make_store("mongo", "mongodb://localhost:27017")
    coll = store._coll

    if args.count_only:
        print(f"total documents: {store.count()}")
        return 0

    if args.id is not None:
        doc = coll.find_one({"id": args.id})
        print(json.dumps(doc, default=str) if doc else f"no document with id={args.id}")
        return 0

    docs = sorted(coll.find({}), key=lambda d: d.get("id"))
    print(f"{'id':<6}{'name':<12}{'price':<10}updatedAt")
    print("-" * 48)
    for d in docs:
        print(f"{d.get('id'):<6}{str(d.get('name')):<12}{d.get('price'):<10}{d.get('updatedAt')}")
    print("-" * 48)
    print(f"total documents: {store.count()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
