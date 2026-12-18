# order-sync-outbox

Syncs orders from a fictional online store (**Brightleaf Goods**) to a fictional ERP (**LedgerLine**) without losing or double-applying any order. Processes crash, networks drop requests and messages get redelivered. All companies, people and orders here are made up.

It uses three patterns together:

| Pattern | What it guarantees | Where |
|---|---|---|
| **Transactional outbox** | An order change and the event describing it are committed together, or not at all | `order_sync/store.py` |
| **At-least-once relay** | Every committed event eventually reaches the ERP (or is dead-lettered after N attempts) | `order_sync/relay.py` |
| **Idempotent consumer** | Applying the same event twice, or an older one after a newer one, changes nothing | `order_sync/erp.py` |
| **Reconciliation report** | Any drift that still happens (dead letters, manual edits, bugs) gets detected and listed | `order_sync/reconcile.py` |

## The design decision that matters most

**Never write to two systems in one step. Write the event to the same local database as the order, in the same transaction, and let a separate relay deliver it.**

The obvious approach is "save the order, then call the ERP API". That is a dual write, and it breaks whenever the process dies between the two calls: the order exists but the ERP never hears about it, or the other way round. The outbox swaps that for one atomic local commit. The relay then delivers *before* it marks an event as published, so a crash can only cause a **redelivery**, never a loss. A redelivery is harmless because the ERP records each `event_id` in a `processed_events` table in the same transaction as the order upsert, and ignores any snapshot whose `version` is older than the one it already holds.

So the system accepts duplicates (at-least-once delivery) and makes them harmless (idempotency), which in practice gives effectively-once processing.

## Architecture

```mermaid
flowchart LR
    subgraph Store["Brightleaf Goods store (store.db)"]
        API["place_order / update_status"] -->|"one transaction"| O[(orders)]
        API -->|"same transaction"| OB[(outbox)]
    end

    R["Outbox relay<br/>deliver, then mark published<br/>retries, then dead letter"]
    OB -->|"poll pending"| R
    R -->|"mark published / attempts++"| OB

    R -->|"at-least-once<br/>may duplicate or fail"| T{{Transport}}

    subgraph ERP["LedgerLine ERP (erp.db)"]
        C["Idempotent consumer"] -->|"one transaction"| PE[(processed_events)]
        C -->|"upsert if newer version"| EO[(erp_orders)]
    end
    T --> C

    REC["Reconciliation report"] -.->|read| O
    REC -.->|read| OB
    REC -.->|read| EO
```

### Failure points simulated

`order_sync/faults.py` defines named crash points that the demo and tests arm on purpose:

| Crash point | What happens | Why it is safe |
|---|---|---|
| `store.between_order_and_outbox` | Store dies after inserting the order row, before the outbox row | Same transaction, so both roll back. No orphan order |
| `relay.before_deliver` | Relay dies before sending | Event is still `pending` and gets sent on restart |
| `relay.after_deliver` | ERP applied the event, relay dies before marking it published | Event is redelivered; consumer returns `duplicate` |
| `erp.before_commit` | ERP dies mid-apply | Ledger row and order upsert roll back together; retry applies cleanly |
| Transport `duplicate_ids` | Broker delivers the same message twice | Second delivery is a no-op |
| Transport `fail_ids` | ERP unreachable | Retries with an attempt counter, then `dead` status after `max_attempts` |

The relay also keeps **per-order ordering**: if an event for order X fails, later events for X in the same batch are held back while other orders keep flowing. If ordering still gets broken (say, after a dead letter), the version check stops an old snapshot from overwriting a newer one.

## Project layout

```
order_sync/
  db.py         schemas for both databases + explicit transaction helper
  store.py      order writes + outbox insert in one transaction
  relay.py      polls outbox, delivers, marks published, retries, dead-letters
  transport.py  in-process "network" that can drop or duplicate deliveries
  erp.py        idempotent consumer (event ledger + version guard)
  reconcile.py  diff store vs ERP, render report
  faults.py     deterministic crash injection
  demo.py       end-to-end scenario walkthrough
tests/          pytest suite covering core logic and every failure path
```

## How to run

Requires Python 3.11+. The runtime uses only the standard library; pytest is the only dependency.

```bash
# install
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# demo (uses a temp directory; set ORDER_SYNC_DATA_DIR to keep the .db files)
python -m order_sync.demo

# tests
pytest -q
```

## Sample output

```
=== 1. Happy path: place 3 orders, relay them ===
delivered=3 results={'applied': 3}

=== 2. Store crashes between order insert and outbox insert ===
crash: simulated crash at store.between_order_and_outbox
order rows for BLG-1004 after crash: 0 (transaction rolled back, no orphan)
customer retried checkout: order + event written together

=== 3. Relay crashes AFTER the ERP applied the event, BEFORE marking it published ===
crash: simulated crash at relay.after_deliver
outbox pending after crash: 1
relay restarted: delivered=1 results={'duplicate': 1}  <- redelivery deduped

=== 4. Broker delivers the same event twice ===
deliveries for that event: ['applied', 'duplicate']

=== 5. ERP crashes mid-transaction ===
crash: simulated crash at erp.before_commit
ERP status for BLG-1002 after crash: placed (rolled back)
retry: delivered=1 results={'applied': 1}

=== 6. ERP outage longer than the retry budget -> dead letter ===
failed attempts=3 dead_lettered=1

=== 7. Someone edits the ERP by hand ===
ERP total for BLG-1004 changed to 9999

=== 8. Reconciliation ===
Reconciliation report
  store orders   : 4
  ERP orders     : 4
  matched        : 2
  pending events : 0
  dead events    : 1
  mismatches     : 2
    - [field_mismatch] BLG-1003: status: store='shipped' erp='placed'; version: store=2 erp=1
    - [field_mismatch] BLG-1004: total_cents: store=7800 erp=9999
  result         : MISMATCHES FOUND
```

The two mismatches were caused on purpose (a dead-lettered update and a manual ERP edit), and reconciliation catches both.

```
$ pytest -q
.......................                                                  [100%]
23 passed
```

## Production notes

**Deployment**
- Swap SQLite for the store's real database (for example Postgres). The outbox table must live in the *same* database as `orders`, or the pattern does not work.
- Run the relay as its own worker process. With several relay replicas, claim rows with `SELECT ... FOR UPDATE SKIP LOCKED` (Postgres) so two workers don't grab the same batch. Or tail the database's change log with CDC (for example Debezium) and skip polling altogether.
- Swap the in-process `Transport` for a real broker (Kafka, SQS, RabbitMQ) or the ERP's HTTP API. Send `event_id` as an idempotency key in both cases.
- Add exponential backoff with jitter between retries (this demo retries on the next relay pass), plus a job that archives published outbox rows so the table stays small.

**Monitoring**
- Outbox lag: age of the oldest `pending` event. The main health signal; alert if it exceeds a few minutes.
- Count of `dead` events: alert when above zero. Each one needs a person to look at it or replay it.
- Consumer `duplicate` / `stale` rates: a sudden jump points to relay crash loops or broker redelivery storms.
- Run reconciliation on a schedule (for example nightly), send the report to the ops channel and page when mismatches stay unresolved.

**Next steps**
- A replay CLI that moves `dead` events back to `pending` after the cause is fixed.
- Auto-repair for reconciliation: emit a fresh snapshot event for each mismatched order instead of only reporting it.
- Prune `processed_events` past a retention window that is longer than the broker's maximum redelivery window.
- Use structured JSON logs carrying `event_id` and `order_id` so a single order can be traced end to end.
- Line-item level data and partial updates; right now events carry a full order snapshot, which keeps the consumer simple.
