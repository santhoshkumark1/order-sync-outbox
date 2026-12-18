import pytest

from order_sync.db import connect, init_erp, init_store
from order_sync.erp import ErpConsumer
from order_sync.faults import Faults
from order_sync.relay import OutboxRelay
from order_sync.transport import Transport


class System:
    def __init__(self, tmp_path):
        self.store = connect(str(tmp_path / "store.db"))
        self.erp = connect(str(tmp_path / "erp.db"))
        init_store(self.store)
        init_erp(self.erp)
        self.faults = Faults()
        self.consumer = ErpConsumer(self.erp, self.faults)
        self.transport = Transport(self.consumer)
        self.relay = OutboxRelay(self.store, self.transport, self.faults, max_attempts=3)

    def erp_order(self, order_id):
        return self.erp.execute("SELECT * FROM erp_orders WHERE order_id = ?", (order_id,)).fetchone()

    def outbox(self):
        return self.store.execute("SELECT * FROM outbox ORDER BY rowid").fetchall()


@pytest.fixture
def system(tmp_path):
    s = System(tmp_path)
    yield s
    s.store.close()
    s.erp.close()
