import pytest

from order_sync.faults import SimulatedCrash
from order_sync.store import place_order, update_status


def test_happy_path_delivers_everything(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    place_order(system.store, "BLG-2", "Tomas Reyvik", 2000)
    stats = system.relay.drain()
    assert stats.delivered == 2
    assert all(r["status"] == "published" for r in system.outbox())
    assert system.erp_order("BLG-2")["total_cents"] == 2000


def test_crash_after_deliver_causes_redelivery_that_is_deduped(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    system.faults.arm("relay.after_deliver")
    with pytest.raises(SimulatedCrash):
        system.relay.run_once()
    # ERP applied it, but the outbox still says pending.
    assert system.erp_order("BLG-1") is not None
    assert system.outbox()[0]["status"] == "pending"

    stats = system.relay.drain()
    assert stats.results == {"duplicate": 1}
    assert system.outbox()[0]["status"] == "published"
    assert system.erp.execute("SELECT COUNT(*) FROM erp_orders").fetchone()[0] == 1


def test_crash_before_deliver_loses_nothing(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    system.faults.arm("relay.before_deliver")
    with pytest.raises(SimulatedCrash):
        system.relay.run_once()
    assert system.erp_order("BLG-1") is None
    assert system.relay.drain().results == {"applied": 1}


def test_duplicate_delivery_applied_once(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    eid = system.outbox()[0]["event_id"]
    system.transport.duplicate_ids.add(eid)
    system.relay.drain()
    assert [r.value for _, r in system.transport.deliveries] == ["applied", "duplicate"]


def test_transient_failure_retries_then_succeeds(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    eid = system.outbox()[0]["event_id"]
    system.transport.fail_ids[eid] = 2
    stats = system.relay.drain()
    assert stats.failed == 2 and stats.delivered == 1
    row = system.outbox()[0]
    assert row["status"] == "published" and row["attempts"] == 3 and row["last_error"] is None


def test_persistent_failure_dead_letters(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    eid = system.outbox()[0]["event_id"]
    system.transport.fail_ids[eid] = 99
    stats = system.relay.drain()
    assert stats.dead_lettered == 1
    row = system.outbox()[0]
    assert row["status"] == "dead" and row["attempts"] == 3
    assert "unreachable" in row["last_error"]


def test_failed_event_blocks_later_events_for_same_order_only(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    update_status(system.store, "BLG-1", "paid")
    place_order(system.store, "BLG-2", "Tomas Reyvik", 2000)
    first = system.outbox()[0]["event_id"]
    system.transport.fail_ids[first] = 1

    stats = system.relay.run_once()
    assert stats.failed == 1 and stats.delivered == 1  # only BLG-2 went through
    assert system.erp_order("BLG-1") is None

    system.relay.drain()
    row = system.erp_order("BLG-1")
    assert (row["status"], row["version"]) == ("paid", 2)


def test_repeated_crashes_converge(system):
    for i in range(5):
        place_order(system.store, f"BLG-{i}", "Mira Oakhurst", 100 * i)
    system.faults.arm("relay.after_deliver", times=3)
    for _ in range(3):
        with pytest.raises(SimulatedCrash):
            system.relay.run_once()
    system.relay.drain()
    assert all(r["status"] == "published" for r in system.outbox())
    assert system.erp.execute("SELECT COUNT(*) FROM erp_orders").fetchone()[0] == 5
