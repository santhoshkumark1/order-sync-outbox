"""The network between relay and ERP, with knobs for misbehaviour."""

from __future__ import annotations

from dataclasses import dataclass, field

from .erp import ApplyResult, ErpConsumer, Event


class TransportError(ConnectionError):
    pass


@dataclass
class Transport:
    """Delivers events to the consumer.

    ``duplicate_ids``: event_ids delivered twice (a redelivering broker).
    ``fail_ids``: event_id -> number of upcoming deliveries that fail
    before reaching the consumer (timeouts, 503s).
    """

    consumer: ErpConsumer
    duplicate_ids: set[str] = field(default_factory=set)
    fail_ids: dict[str, int] = field(default_factory=dict)
    deliveries: list[tuple[str, ApplyResult]] = field(default_factory=list)

    def send(self, event: Event) -> ApplyResult:
        remaining = self.fail_ids.get(event.event_id, 0)
        if remaining > 0:
            self.fail_ids[event.event_id] = remaining - 1
            raise TransportError(f"ERP unreachable for {event.event_id}")
        result = self.consumer.handle(event)
        self.deliveries.append((event.event_id, result))
        if event.event_id in self.duplicate_ids:
            self.duplicate_ids.discard(event.event_id)
            self.deliveries.append((event.event_id, self.consumer.handle(event)))
        return result
