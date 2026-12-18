"""End-to-end demo: happy path, crashes, duplicates, outages, reconciliation.

Run with:  python -m order_sync.demo
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

from .db import connect, init_erp, init_store
from .erp import ErpConsumer
from .faults import Faults, SimulatedCrash
from .reconcile import reconcile
from .relay import OutboxRelay
from .store import place_order, update_status
from .transport import Transport


def step(title: str) -> None:
    print(f"\n=== {title} ===")


def run(data_dir: Path) -> int:
    store_db, erp_db = data_dir / "store.db", data_dir / "erp.db"
    for p in (store_db, erp_db):
        p.unlink(missing_ok=True)
    store, erp = connect(str(store_db)), connect(str(erp_db))
    init_store(store)
    init_erp(erp)

    faults = Faults()
    consumer = ErpConsumer(erp, faults)
    transport = Transport(consumer)
    relay = OutboxRelay(store, transport, faults, max_attempts=3)

    step("1. Happy path: place 3 orders, relay them")
    for oid, who, cents in [("BLG-1001", "Ada Fernhill", 4599),
                            ("BLG-1002", "Tomas Reyvik", 12900),
                            ("BLG-1003", "Mira Oakhurst", 2350)]:
        place_order(store, oid, who, cents)
    s = relay.drain()
    print(f"delivered={s.delivered} results={s.results}")

    step("2. Store crashes between order insert and outbox insert")
    faults.arm("store.between_order_and_outbox")
    try:
        place_order(store, "BLG-1004", "Jun Calloway", 7800, faults)
    except SimulatedCrash as exc:
        print(f"crash: {exc}")
    exists = store.execute("SELECT COUNT(*) FROM orders WHERE order_id='BLG-1004'").fetchone()[0]
    print(f"order rows for BLG-1004 after crash: {exists} (transaction rolled back, no orphan)")
    place_order(store, "BLG-1004", "Jun Calloway", 7800, faults)
    print("customer retried checkout: order + event written together")

    step("3. Relay crashes AFTER the ERP applied the event, BEFORE marking it published")
    faults.arm("relay.after_deliver")
    try:
        relay.run_once()
    except SimulatedCrash as exc:
        print(f"crash: {exc}")
    print(f"outbox pending after crash: {len(relay.pending())}")
    s = relay.drain()
    print(f"relay restarted: delivered={s.delivered} results={s.results}  <- redelivery deduped")

    step("4. Broker delivers the same event twice")
    update_status(store, "BLG-1001", "paid")
    ev = relay.pending()[0]["event_id"]
    transport.duplicate_ids.add(ev)
    relay.drain()
    print("deliveries for that event:", [r.value for i, r in transport.deliveries if i == ev])

    step("5. ERP crashes mid-transaction")
    update_status(store, "BLG-1002", "paid")
    faults.arm("erp.before_commit")
    try:
        relay.run_once()
    except SimulatedCrash as exc:
        print(f"crash: {exc}")
    row = erp.execute("SELECT status FROM erp_orders WHERE order_id='BLG-1002'").fetchone()
    print(f"ERP status for BLG-1002 after crash: {row['status']} (rolled back)")
    s = relay.drain()
    print(f"retry: delivered={s.delivered} results={s.results}")

    step("6. ERP outage longer than the retry budget -> dead letter")
    update_status(store, "BLG-1003", "shipped")
    ev = relay.pending()[0]["event_id"]
    transport.fail_ids[ev] = 10
    s = relay.drain()
    print(f"failed attempts={s.failed} dead_lettered={s.dead_lettered}")

    step("7. Someone edits the ERP by hand")
    erp.execute("UPDATE erp_orders SET total_cents = 9999 WHERE order_id = 'BLG-1004'")
    print("ERP total for BLG-1004 changed to 9999")

    step("8. Reconciliation")
    report = reconcile(store, erp)
    print(report.render())

    store.close()
    erp.close()
    return 0 if len(report.mismatches) == 2 else 1  # the two we caused on purpose


def main() -> int:
    configured = os.environ.get("ORDER_SYNC_DATA_DIR")
    if configured:
        path = Path(configured)
        path.mkdir(parents=True, exist_ok=True)
        return run(path)
    with tempfile.TemporaryDirectory() as tmp:
        return run(Path(tmp))


if __name__ == "__main__":
    raise SystemExit(main())
