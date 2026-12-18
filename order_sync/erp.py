"""ERP side: an idempotent consumer.

Delivery is at-least-once, so every event may arrive more than once and,
after retries, out of order. Two guards make applying it safe:

1. ``processed_events`` - if the event_id was already applied, do nothing.
2. ``version`` - events carry a full order snapshot with a monotonically
   increasing version; an older snapshot never overwrites a newer one.

The ledger insert and the order upsert happen in the same ERP transaction,
so a crash mid-apply leaves neither behind.
"""

from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from enum import Enum

from .clock import utc_now
from .db import transaction
from .faults import NO_FAULTS, Faults


class ApplyResult(str, Enum):
    APPLIED = "applied"
    DUPLICATE = "duplicate"  # same event_id seen before
    STALE = "stale"  # newer version already stored


@dataclass(frozen=True)
class Event:
    event_id: str
    event_type: str
    payload: dict

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "Event":
        return cls(row["event_id"], row["event_type"], json.loads(row["payload"]))


class ErpConsumer:
    def __init__(self, conn: sqlite3.Connection, faults: Faults = NO_FAULTS) -> None:
        self.conn = conn
        self.faults = faults

    def handle(self, event: Event) -> ApplyResult:
        p = event.payload
        with transaction(self.conn):
            inserted = self.conn.execute(
                "INSERT OR IGNORE INTO processed_events (event_id, processed_at) VALUES (?, ?)",
                (event.event_id, utc_now()),
            ).rowcount
            if inserted == 0:
                return ApplyResult.DUPLICATE

            current = self.conn.execute(
                "SELECT version FROM erp_orders WHERE order_id = ?", (p["order_id"],)
            ).fetchone()
            if current is not None and current["version"] >= p["version"]:
                return ApplyResult.STALE

            self.conn.execute(
                """
                INSERT INTO erp_orders (order_id, customer, total_cents, status, version, synced_at)
                VALUES (:order_id, :customer, :total_cents, :status, :version, :now)
                ON CONFLICT (order_id) DO UPDATE SET
                    customer = excluded.customer,
                    total_cents = excluded.total_cents,
                    status = excluded.status,
                    version = excluded.version,
                    synced_at = excluded.synced_at
                """,
                {**p, "now": utc_now()},
            )
            # A crash here must roll back the ledger row too, or the event
            # would be "seen" but never applied.
            self.faults.maybe_crash("erp.before_commit")
        return ApplyResult.APPLIED
