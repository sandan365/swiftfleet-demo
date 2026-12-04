import contextlib
import hashlib
import json
import sqlite3
import time
import uuid
from . import settings as S

DEFAULT_CONTROLS = {"workers": 2, "worker_delay_ms": 150, "paused": False,
                    "rate_limit_rps": 20, "max_pending": 150, "sale_enabled": True}


@contextlib.contextmanager
def connect():
    S.directories()
    db = sqlite3.connect(S.DB, timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA busy_timeout=10000")
    try:
        yield db
    finally:
        db.close()


@contextlib.contextmanager
def transaction():
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise


def init():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript('''
        CREATE TABLE IF NOT EXISTS orders (
          id TEXT PRIMARY KEY, idem_key TEXT UNIQUE NOT NULL, payload_hash TEXT NOT NULL,
          created REAL NOT NULL, updated REAL NOT NULL, service TEXT NOT NULL,
          zone TEXT NOT NULL, status TEXT NOT NULL, transport TEXT NOT NULL,
          payload TEXT NOT NULL, response TEXT NOT NULL, lease_until REAL DEFAULT 0,
          attempts INTEGER DEFAULT 0, completed REAL);
        CREATE INDEX IF NOT EXISTS orders_queue ON orders(status, created);
        CREATE TABLE IF NOT EXISTS outbox (
          id TEXT PRIMARY KEY, payload TEXT NOT NULL, published INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS dead_letters (
          event_key TEXT PRIMARY KEY, created REAL, reason TEXT, payload TEXT);
        CREATE TABLE IF NOT EXISTS controls (id INTEGER PRIMARY KEY CHECK(id=1), value TEXT);
        CREATE TABLE IF NOT EXISTS tickets (
          id TEXT PRIMARY KEY, category TEXT, state TEXT, created REAL, updated REAL, body TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS one_open_ticket ON tickets(category) WHERE state='open';
        CREATE TABLE IF NOT EXISTS audit (id INTEGER PRIMARY KEY, created REAL, actor TEXT, body TEXT);
        ''')
        db.execute("INSERT OR IGNORE INTO controls VALUES (1, ?)", (json.dumps(DEFAULT_CONTROLS),))


def controls():
    with connect() as db:
        return json.loads(db.execute("SELECT value FROM controls WHERE id=1").fetchone()[0])


def update_controls(patch, actor="operator"):
    with transaction() as db:
        old = json.loads(db.execute("SELECT value FROM controls WHERE id=1").fetchone()[0])
        new = {**old, **patch}
        db.execute("UPDATE controls SET value=? WHERE id=1", (json.dumps(new),))
        db.execute("INSERT INTO audit(created,actor,body) VALUES (?,?,?)",
                   (time.time(), actor, json.dumps({"before": old, "after": new})))
    return new


def digest(payload):
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def existing(key, payload):
    with connect() as db:
        row = db.execute("SELECT payload_hash,response FROM orders WHERE idem_key=?", (key,)).fetchone()
    if row:
        if row["payload_hash"] != digest(payload):
            raise ValueError("Idempotency key was already used with different input")
        return json.loads(row["response"])


class QueueFull(Exception):
    pass


def accept(key, payload, quoted, transport="sqlite", eta=None):
    now, oid = time.time(), str(uuid.uuid4())
    with transaction() as db:
        row = db.execute("SELECT payload_hash,response FROM orders WHERE idem_key=?", (key,)).fetchone()
        if row:
            if row["payload_hash"] != digest(payload):
                raise ValueError("Idempotency key was already used with different input")
            return json.loads(row["response"]), False
        cfg = json.loads(db.execute("SELECT value FROM controls WHERE id=1").fetchone()[0])
        count = db.execute("SELECT COUNT(*) FROM orders WHERE status IN ('accepted','ready','processing')").fetchone()[0]
        if count >= cfg["max_pending"]:
            raise QueueFull("Pending queue is full; retry later with the same key")
        response = {"order_id": oid, "status": "accepted", "quote": quoted, "eta": eta}
        state = "accepted" if transport == "kafka" else "ready"
        db.execute("""INSERT INTO orders
          (id,idem_key,payload_hash,created,updated,service,zone,status,transport,payload,response)
          VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
          (oid, key, digest(payload), now, now, payload["service"], payload["zone"], state,
           transport, json.dumps(payload), json.dumps(response)))
        if transport == "kafka":
            db.execute("INSERT INTO outbox(id,payload) VALUES (?,?)",
                       (oid, json.dumps({"schema_version": 1, "order_id": oid, "request": payload})))
    return response, True


def claim():
    now = time.time()
    with transaction() as db:
        # A crash after claiming is recovered after a 30-second lease expires.
        db.execute("UPDATE orders SET status='ready' WHERE status='processing' AND lease_until<?", (now,))
        row = db.execute("SELECT * FROM orders WHERE status='ready' ORDER BY created LIMIT 1").fetchone()
        if not row:
            return None
        db.execute("UPDATE orders SET status='processing',lease_until=?,attempts=attempts+1,updated=? WHERE id=?",
                   (now+30, now, row["id"]))
        return dict(row)


def complete(oid):
    now = time.time()
    with transaction() as db:
        row = db.execute("SELECT created FROM orders WHERE id=? AND status='processing'", (oid,)).fetchone()
        if not row:
            return None
        db.execute("UPDATE orders SET status='completed',completed=?,updated=?,lease_until=0 WHERE id=?", (now, now, oid))
        return now-row[0]


def release_failed(oid, error):
    with transaction() as db:
        row = db.execute("SELECT attempts,payload FROM orders WHERE id=?", (oid,)).fetchone()
        if row["attempts"] >= 3:
            db.execute("UPDATE orders SET status='failed',updated=? WHERE id=?", (time.time(), oid))
            db.execute("INSERT OR IGNORE INTO dead_letters VALUES (?,?,?,?)",
                       (oid, time.time(), str(error)[:500], row["payload"]))
        else:
            db.execute("UPDATE orders SET status='ready',lease_until=0 WHERE id=?", (oid,))


def dispatch_event(event):
    if not isinstance(event, dict) or event.get("schema_version") != 1 or not isinstance(event.get("order_id"), str):
        raise ValueError("Invalid event envelope")
    with transaction() as db:
        row = db.execute("SELECT payload FROM orders WHERE id=?", (event["order_id"],)).fetchone()
        if not row or json.loads(row[0]) != event.get("request"):
            raise ValueError("Unknown order or mismatched persisted request")
        # Replayed Kafka events cannot reset completed/processing orders.
        db.execute("UPDATE orders SET status='ready',updated=? WHERE id=? AND status='accepted'",
                   (time.time(), event["order_id"]))


def quarantine(key, raw, reason):
    with connect() as db:
        db.execute("INSERT OR IGNORE INTO dead_letters VALUES (?,?,?,?)",
                   (key, time.time(), str(reason)[:500], raw[:4000]))


def snapshot():
    with connect() as db:
        counts = {r[0]: r[1] for r in db.execute("SELECT status,COUNT(*) FROM orders GROUP BY status")}
        oldest = db.execute("SELECT MIN(created) FROM orders WHERE status IN ('accepted','ready','processing')").fetchone()[0]
        recent = [dict(r) for r in db.execute("SELECT id,service,zone,status,created,completed FROM orders ORDER BY created DESC LIMIT 30")]
        outbox = db.execute("SELECT COUNT(*) FROM outbox WHERE published=0").fetchone()[0]
        dlq = db.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]
    return {"counts": counts, "pending": sum(counts.get(x, 0) for x in ('accepted','ready','processing')),
            "oldest_pending_seconds": 0 if oldest is None else time.time()-oldest,
            "unpublished": outbox, "dead_letters": dlq, "recent_orders": recent}


def upsert_ticket(category, body):
    now = time.time()
    with transaction() as db:
        row = db.execute("SELECT id FROM tickets WHERE category=? AND state='open'", (category,)).fetchone()
        if row:
            db.execute("UPDATE tickets SET updated=?,body=? WHERE id=?", (now, json.dumps(body), row[0]))
            return row[0], False
        tid = str(uuid.uuid4())[:8]
        db.execute("INSERT INTO tickets VALUES (?,?,?,?,?,?)", (tid, category, "open", now, now, json.dumps(body)))
        return tid, True


def resolve_ticket(category):
    with connect() as db:
        db.execute("UPDATE tickets SET state='resolved',updated=? WHERE category=? AND state='open'", (time.time(), category))
