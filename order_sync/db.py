"""SQLite connection helpers and schemas for the two fictional systems.

The store (Brightleaf Goods, a fictional online shop) and the ERP (LedgerLine,
a fictional back-office system) each own a separate database. Nothing ever
writes to both in one transaction; the outbox relay is the only bridge.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from typing import Iterator

STORE_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders (
    order_id     TEXT PRIMARY KEY,
    customer     TEXT NOT NULL,
    total_cents  INTEGER NOT NULL CHECK (total_cents >= 0),
    status       TEXT NOT NULL,
    version      INTEGER NOT NULL,
    updated_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS outbox (
    event_id      TEXT PRIMARY KEY,
    aggregate_id  TEXT NOT NULL,
    event_type    TEXT NOT NULL,
    payload       TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'published', 'dead')),
    attempts      INTEGER NOT NULL DEFAULT 0,
    last_error    TEXT,
    published_at  TEXT
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending ON outbox (status, created_at);
"""

ERP_SCHEMA = """
CREATE TABLE IF NOT EXISTS erp_orders (
    order_id     TEXT PRIMARY KEY,
    customer     TEXT NOT NULL,
    total_cents  INTEGER NOT NULL,
    status       TEXT NOT NULL,
    version      INTEGER NOT NULL,
    synced_at    TEXT NOT NULL
);

-- Idempotency ledger: one row per event the ERP has already applied.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id      TEXT PRIMARY KEY,
    processed_at  TEXT NOT NULL
);
"""


def connect(path: str) -> sqlite3.Connection:
    """Open a connection in autocommit mode; transactions are explicit."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_store(conn: sqlite3.Connection) -> None:
    conn.executescript(STORE_SCHEMA)


def init_erp(conn: sqlite3.Connection) -> None:
    conn.executescript(ERP_SCHEMA)


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """BEGIN IMMEDIATE ... COMMIT, or ROLLBACK on any exception."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")
