import pytest

from order_sync.erp import ApplyResult, Event
from order_sync.faults import SimulatedCrash


def event(eid, version, status="placed", order_id="BLG-1"):
    return Event(eid, "OrderUpdated", {
        "order_id": order_id, "customer": "Ada Fernhill",
        "total_cents": 1000, "status": status, "version": version,
    })


def test_applies_new_event(system):
    assert system.consumer.handle(event("e1", 1)) is ApplyResult.APPLIED
    assert system.erp_order("BLG-1")["status"] == "placed"


def test_same_event_twice_is_a_noop(system):
    system.consumer.handle(event("e1", 1))
    assert system.consumer.handle(event("e1", 1)) is ApplyResult.DUPLICATE
    assert system.erp.execute("SELECT COUNT(*) FROM erp_orders").fetchone()[0] == 1


def test_older_version_never_overwrites_newer(system):
    system.consumer.handle(event("e2", 2, status="paid"))
    assert system.consumer.handle(event("e1", 1, status="placed")) is ApplyResult.STALE
    row = system.erp_order("BLG-1")
    assert (row["status"], row["version"]) == ("paid", 2)


def test_crash_mid_apply_rolls_back_ledger_too(system):
    system.faults.arm("erp.before_commit")
    with pytest.raises(SimulatedCrash):
        system.consumer.handle(event("e1", 1))
    assert system.erp_order("BLG-1") is None
    assert system.erp.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0] == 0
    # The retry must apply, not be mistaken for a duplicate.
    assert system.consumer.handle(event("e1", 1)) is ApplyResult.APPLIED
