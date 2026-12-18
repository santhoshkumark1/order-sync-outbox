import json

import pytest

from order_sync.faults import SimulatedCrash
from order_sync.store import OrderNotFound, place_order, update_status


def test_place_order_writes_order_and_event_together(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000, faults=system.faults)
    (event,) = system.outbox()
    assert event["event_type"] == "OrderPlaced"
    assert event["status"] == "pending"
    assert json.loads(event["payload"]) == {
        "order_id": "BLG-1", "customer": "Ada Fernhill",
        "total_cents": 1000, "status": "placed", "version": 1,
    }


def test_crash_between_order_and_outbox_leaves_nothing(system):
    system.faults.arm("store.between_order_and_outbox")
    with pytest.raises(SimulatedCrash):
        place_order(system.store, "BLG-1", "Ada Fernhill", 1000, faults=system.faults)
    assert system.store.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0
    assert system.outbox() == []


def test_crash_during_update_keeps_old_state(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000, faults=system.faults)
    system.faults.arm("store.between_order_and_outbox")
    with pytest.raises(SimulatedCrash):
        update_status(system.store, "BLG-1", "paid", faults=system.faults)
    row = system.store.execute("SELECT status, version FROM orders").fetchone()
    assert (row["status"], row["version"]) == ("placed", 1)
    assert len(system.outbox()) == 1


def test_update_bumps_version(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000, faults=system.faults)
    order = update_status(system.store, "BLG-1", "paid", faults=system.faults)
    assert order.version == 2
    assert json.loads(system.outbox()[-1]["payload"])["version"] == 2


def test_update_rejects_unknown_status_and_order(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000, faults=system.faults)
    with pytest.raises(ValueError):
        update_status(system.store, "BLG-1", "teleported")
    with pytest.raises(OrderNotFound):
        update_status(system.store, "BLG-404", "paid")
