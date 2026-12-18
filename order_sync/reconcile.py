"""Reconciliation: compare store and ERP and report every mismatch.

The outbox makes divergence rare, not impossible: events can be
dead-lettered, someone can edit the ERP by hand, a bug can ship. A periodic
report that diffs the two systems is the safety net that catches it.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field

COMPARED_FIELDS = ("customer", "total_cents", "status", "version")


@dataclass(frozen=True)
class Mismatch:
    order_id: str
    kind: str  # missing_in_erp | unknown_in_erp | field_mismatch
    details: str


@dataclass
class ReconciliationReport:
    store_count: int
    erp_count: int
    matched: int
    pending_events: int
    dead_events: int
    mismatches: list[Mismatch] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.mismatches

    def render(self) -> str:
        lines = [
            "Reconciliation report",
            f"  store orders   : {self.store_count}",
            f"  ERP orders     : {self.erp_count}",
            f"  matched        : {self.matched}",
            f"  pending events : {self.pending_events}",
            f"  dead events    : {self.dead_events}",
            f"  mismatches     : {len(self.mismatches)}",
        ]
        for m in self.mismatches:
            lines.append(f"    - [{m.kind}] {m.order_id}: {m.details}")
        lines.append("  result         : " + ("OK" if self.ok else "MISMATCHES FOUND"))
        return "\n".join(lines)


def reconcile(store_conn: sqlite3.Connection, erp_conn: sqlite3.Connection) -> ReconciliationReport:
    cols = ", ".join(("order_id",) + COMPARED_FIELDS)
    store = {r["order_id"]: r for r in store_conn.execute(f"SELECT {cols} FROM orders")}
    erp = {r["order_id"]: r for r in erp_conn.execute(f"SELECT {cols} FROM erp_orders")}
    pending_ids = {
        r["aggregate_id"]
        for r in store_conn.execute("SELECT aggregate_id FROM outbox WHERE status = 'pending'")
    }
    counts = dict(
        store_conn.execute("SELECT status, COUNT(*) FROM outbox GROUP BY status").fetchall()
    )

    mismatches: list[Mismatch] = []
    matched = 0
    for order_id in sorted(store.keys() | erp.keys()):
        s, e = store.get(order_id), erp.get(order_id)
        note = " (events still pending)" if order_id in pending_ids else ""
        if e is None:
            mismatches.append(Mismatch(order_id, "missing_in_erp", "order not in ERP" + note))
            continue
        if s is None:
            mismatches.append(Mismatch(order_id, "unknown_in_erp", "ERP has an order the store does not"))
            continue
        diffs = [f"{f}: store={s[f]!r} erp={e[f]!r}" for f in COMPARED_FIELDS if s[f] != e[f]]
        if diffs:
            mismatches.append(Mismatch(order_id, "field_mismatch", "; ".join(diffs) + note))
        else:
            matched += 1

    return ReconciliationReport(
        store_count=len(store),
        erp_count=len(erp),
        matched=matched,
        pending_events=counts.get("pending", 0),
        dead_events=counts.get("dead", 0),
        mismatches=mismatches,
    )
