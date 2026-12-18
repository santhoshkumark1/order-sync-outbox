"""Outbox relay: reads pending events and pushes them to the ERP.

Order of operations per event: deliver, then mark published. If the process
dies between those two steps the event stays 'pending' and is delivered again
on the next run. That is the at-least-once guarantee; the ERP consumer's
idempotency turns it into effectively-once.
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field

from .clock import utc_now
from .erp import ApplyResult, Event
from .faults import NO_FAULTS, Faults
from .transport import Transport, TransportError


@dataclass
class RelayStats:
    delivered: int = 0
    failed: int = 0
    dead_lettered: int = 0
    results: dict[str, int] = field(default_factory=dict)


class OutboxRelay:
    def __init__(
        self,
        store_conn: sqlite3.Connection,
        transport: Transport,
        faults: Faults = NO_FAULTS,
        max_attempts: int = 5,
        batch_size: int = 100,
    ) -> None:
        self.store = store_conn
        self.transport = transport
        self.faults = faults
        self.max_attempts = max_attempts
        self.batch_size = batch_size

    def pending(self) -> list[sqlite3.Row]:
        # rowid breaks ties so events keep insertion order within a timestamp.
        return self.store.execute(
            "SELECT * FROM outbox WHERE status = 'pending' ORDER BY created_at, rowid LIMIT ?",
            (self.batch_size,),
        ).fetchall()

    def run_once(self) -> RelayStats:
        """Process one batch. A SimulatedCrash propagates, like a real crash."""
        stats = RelayStats()
        blocked: set[str] = set()
        for row in self.pending():
            # Keep per-order ordering: if an earlier event for this order
            # failed in this batch, hold the later ones back.
            if row["aggregate_id"] in blocked:
                continue
            event = Event.from_row(row)
            self.faults.maybe_crash("relay.before_deliver")
            try:
                result = self.transport.send(event)
            except TransportError as exc:
                stats.failed += 1
                blocked.add(row["aggregate_id"])
                if self._record_failure(row, str(exc)):
                    stats.dead_lettered += 1
                continue
            # The dangerous gap: ERP has the event, outbox does not know yet.
            self.faults.maybe_crash("relay.after_deliver")
            self._mark_published(event.event_id)
            stats.delivered += 1
            stats.results[result.value] = stats.results.get(result.value, 0) + 1
        return stats

    def drain(self, max_rounds: int = 20) -> RelayStats:
        """Run batches until nothing is pending or nothing makes progress."""
        total = RelayStats()
        for _ in range(max_rounds):
            if not self.pending():
                break
            s = self.run_once()
            total.delivered += s.delivered
            total.failed += s.failed
            total.dead_lettered += s.dead_lettered
            for k, v in s.results.items():
                total.results[k] = total.results.get(k, 0) + v
            if s.delivered == 0 and s.failed == 0:
                break
        return total

    def _mark_published(self, event_id: str) -> None:
        self.store.execute(
            "UPDATE outbox SET status = 'published', published_at = ?, attempts = attempts + 1,"
            " last_error = NULL WHERE event_id = ?",
            (utc_now(), event_id),
        )

    def _record_failure(self, row: sqlite3.Row, error: str) -> bool:
        attempts = row["attempts"] + 1
        dead = attempts >= self.max_attempts
        self.store.execute(
            "UPDATE outbox SET attempts = ?, last_error = ?, status = ? WHERE event_id = ?",
            (attempts, error, "dead" if dead else "pending", row["event_id"]),
        )
        return dead
