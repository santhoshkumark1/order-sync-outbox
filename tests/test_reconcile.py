from order_sync.reconcile import reconcile
from order_sync.store import place_order, update_status


def test_clean_sync_reports_ok(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    system.relay.drain()
    report = reconcile(system.store, system.erp)
    assert report.ok and report.matched == 1
    assert "result         : OK" in report.render()


def test_detects_missing_in_erp_and_flags_pending(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    report = reconcile(system.store, system.erp)
    (m,) = report.mismatches
    assert m.kind == "missing_in_erp" and "pending" in m.details
    assert report.pending_events == 1


def test_detects_field_drift(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    system.relay.drain()
    system.erp.execute("UPDATE erp_orders SET total_cents = 1 WHERE order_id = 'BLG-1'")
    (m,) = reconcile(system.store, system.erp).mismatches
    assert m.kind == "field_mismatch" and "total_cents: store=1000 erp=1" in m.details


def test_detects_unknown_in_erp(system):
    system.erp.execute(
        "INSERT INTO erp_orders VALUES ('GHOST-1', 'Nobody', 5, 'paid', 1, 'now')"
    )
    (m,) = reconcile(system.store, system.erp).mismatches
    assert m.kind == "unknown_in_erp"


def test_dead_lettered_update_shows_as_stale_status(system):
    place_order(system.store, "BLG-1", "Ada Fernhill", 1000)
    system.relay.drain()
    update_status(system.store, "BLG-1", "shipped")
    eid = system.relay.pending()[0]["event_id"]
    system.transport.fail_ids[eid] = 99
    system.relay.drain()
    report = reconcile(system.store, system.erp)
    assert report.dead_events == 1
    (m,) = report.mismatches
    assert "status: store='shipped' erp='placed'" in m.details
