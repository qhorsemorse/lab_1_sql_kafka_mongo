"""Shared types between the Producer and the Consumer (Python re-implementation).

This mirrors the reference C++ ``lab1::Entry``: a single product record whose
``id`` is the *stable, unique* identifier that is used both as the Kafka message
key and as the MongoDB document key (=> the Consumer's upsert is keyed by ``id``,
so re-delivered messages never create duplicates).
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone

# JSON field name under which ``updated_at`` is emitted. Chosen to match the handout
# example and the original MongoDB documents in mongodata/products.json.
UPDATED_AT_JSON_KEY = "updatedAt"


@dataclass
class Entry:
    """A single product record."""

    id: int = 0
    name: str = ""
    price: float = 0.0
    # Value straight from the SQL ``updated_at`` column, e.g.
    # "2026-10-04 15:12:45.861052+00". It round-trips through Kafka as text and is
    # used both as the Producer change-detection watermark and as the value stored
    # under the JSON "updatedAt" key.
    updated_at: str = ""

    def to_json(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "price": self.price,
            UPDATED_AT_JSON_KEY: self.updated_at,
        }

    @staticmethod
    def from_json(j: dict) -> "Entry":
        return Entry(
            id=int(j.get("id", 0) or 0),
            name=str(j.get("name", "") or ""),
            price=float(j.get("price", 0.0) or 0.0),
            updated_at=str(j.get(UPDATED_AT_JSON_KEY, "") or ""),
        )

    def __str__(self) -> str:
        return (f"Entry(id={self.id}, name={self.name!r}, price={self.price}, "
                f"updated_at={self.updated_at!r})")


def now_iso_z() -> str:
    """Current UTC time as an ISO-8601 string, e.g. '2026-09-10T08:30:00Z'."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
