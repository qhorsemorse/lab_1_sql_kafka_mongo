"""Destination abstraction for the Consumer.

In the reference C++ skeleton the default sink was a JSON file (a stand-in for
MongoDB). The lab grades MongoDB as the real destination, so ``MongoStore`` is
the default here. It is backed by MongoDB's ``replace_one`` upsert
(insert-if-new / update-if-exists keyed by ``id``), which guarantees there are
never uncontrolled duplicates even if Kafka re-delivers a message.
"""
from __future__ import annotations

import json
import os

from common.model import Entry


class Store:
    """Abstract destination for produced documents."""

    def upsert(self, e: Entry) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def delete(self, entry_id: int) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def name(self) -> str:  # pragma: no cover - interface
        raise NotImplementedError

    def count(self) -> int:  # pragma: no cover - interface
        raise NotImplementedError

    def close(self) -> None:  # pragma: no cover - optional cleanup
        pass


class MongoStore(Store):
    """Persists products into MongoDB, keyed by the stable ``id``.

    ``replace_one({id}, doc)`` is an upsert: it inserts a new document when no
    document with that ``id`` exists and otherwise updates the existing one in
    place -> re-delivered messages never create a duplicate.
    """

    def __init__(self, uri: str = "mongodb://localhost:27017",
                 database: str = "shopdb", collection: str = "products"):
        from pymongo import MongoClient

        host, port = "localhost", 27017
        if "://" in uri:
            rest = uri.split("://", 1)[1]
            if "/" in rest:  # drop any trailing database/collection part
                rest = rest.split("/", 1)[0]
            if ":" in rest:
                host, port_s = rest.split(":", 1)
                port = int(port_s)
            else:
                host = rest

        self._client = MongoClient(
            host,
            int(port),
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
        )
        self._coll = self._client[database][collection]

    def upsert(self, e: Entry) -> None:
        # upsert=True -> insert-if-new / update-if-exists keyed by id. This is the
        # whole point of the lab: re-delivered messages never create a duplicate.
        # (default upsert=False would silently ignore inserts of new ids)
        self._coll.replace_one({"id": e.id}, e.to_json(), upsert=True)

    def delete(self, entry_id: int) -> None:
        self._coll.delete_one({"id": entry_id})

    def name(self) -> str:
        return "mongo"

    def count(self) -> int:
        return self._coll.count_documents({})

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass


class FileStore(Store):
    """JSON-file sink keyed by ``id`` (drop-in that mimics MongoDB upserts)."""

    def __init__(self, path: str):
        self._path = path
        self._docs: dict[int, Entry] = {}
        self._load()

    def _load(self) -> None:
        try:
            with open(self._path) as f:
                data = json.load(f)
        except (FileNotFoundError, json.JSONDecodeError):
            return
        if isinstance(data, list):
            for item in data:
                e = Entry.from_json(item)
                self._docs[e.id] = e

    def _save(self) -> None:
        directory = os.path.dirname(self._path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        docs = sorted(self._docs.values(), key=lambda e: e.id)  # deterministic order
        tmp = self._path + ".tmp"
        with open(tmp, "w") as f:
            json.dump([e.to_json() for e in docs], f, indent=2)
        os.replace(tmp, self._path)

    def upsert(self, e: Entry) -> None:
        self._docs[e.id] = e   # overwrite same key -> no duplicate
        self._save()

    def delete(self, entry_id: int) -> None:
        if entry_id in self._docs:
            del self._docs[entry_id]
            self._save()

    def name(self) -> str:
        return "file"

    def count(self) -> int:
        return len(self._docs)


def make_store(kind: str, path: str) -> Store:
    """Factory: 'mongo' (default) or 'file'.

    For ``mongo`` ``path`` is a connection URI (default mongodb://localhost:27017).
    For ``file`` ``path`` is a JSON file path.
    """
    if kind == "mongo":
        uri = path if (path and "://" in path) else "mongodb://localhost:27017"
        return MongoStore(uri=uri)
    if kind == "file":
        return FileStore(path)
    raise ValueError(f"unknown store kind: {kind!r} (expected 'mongo' or 'file')")
