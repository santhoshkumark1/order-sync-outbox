"""Store side: business writes and outbox writes share ONE local transaction."""

from __future__ import annotations

import json
import sqlite3
import uuid
from dataclasses import dataclass

from .clock import utc_now
from .db import transaction
from .faults import NO_FAULTS, Faults

VALID_STATUSES = {"placed", "paid", "shipped", "cancelled"}


class OrderNotFound(LookupError):
    pass


@dataclass(frozen=True)
class Order:
    order_id: str
    customer: str
    total_cents: int
    status: str
    version: int


def _snapshot(order: Order) -> str:
    return json.dumps(
        {
            "order_id": order.order_id,
            "customer": order.customer,
            "total_cents": order.total_cents,
            "status": order.status,
            "version": order.version,
        },
        sort_keys=True,
    )


def _enqueue(conn: sqlite3.Connection, order: Order, event_type: str) -> str:
    event_id = str(uuid.uuid4())
    conn.execute(
        "INSERT INTO outbox (event_id, aggregate_id, event_type, payload, created_at)"
        " VALUES (?, ?, ?, ?, ?)",
        (event_id, order.order_id, event_type, _snapshot(order), utc_now()),
    )
    return event_id


def place_order(
    conn: sqlite3.Connection,
    order_id: str,
    customer: str,
    total_cents: int,
    faults: Faults = NO_FAULTS,
) -> Order:
    """Insert the order and its OrderPlaced event atomically."""
    order = Order(order_id, customer, total_cents, "placed", 1)
    with transaction(conn):
        conn.execute(
            "INSERT INTO orders (order_id, customer, total_cents, status, version, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            (order_id, customer, total_cents, order.status, order.version, utc_now()),
        )
        # A crash here proves the order row cannot exist without its event.
        faults.maybe_crash("store.between_order_and_outbox")
        _enqueue(conn, order, "OrderPlaced")
    return order


def update_status(
    conn: sqlite3.Connection,
    order_id: str,
    status: str,
    faults: Faults = NO_FAULTS,
) -> Order:
    """Change status, bump the version and enqueue OrderUpdated atomically."""
    if status not in VALID_STATUSES:
        raise ValueError(f"unknown status {status!r}")
    with transaction(conn):
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        if row is None:
            raise OrderNotFound(order_id)
        order = Order(row["order_id"], row["customer"], row["total_cents"], status, row["version"] + 1)
        conn.execute(
            "UPDATE orders SET status = ?, version = ?, updated_at = ? WHERE order_id = ?",
            (order.status, order.version, utc_now(), order_id),
        )
        faults.maybe_crash("store.between_order_and_outbox")
        _enqueue(conn, order, "OrderUpdated")
    return order
