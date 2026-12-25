"""Local teaching service. All payments are simulated."""
import os
import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
import settlement

app = FastAPI(title="TicketLab", version="3.0")
ROOT = Path(__file__).resolve().parent
DB = os.getenv("TICKET_DB", str(ROOT / "tickets.db"))


def connect():
    db = sqlite3.connect(DB, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    return db


with closing(connect()) as db:
    db.executescript("""
    PRAGMA journal_mode=WAL;
    CREATE TABLE IF NOT EXISTS shows(
      id INTEGER PRIMARY KEY, capacity INTEGER NOT NULL, left_count INTEGER NOT NULL,
      ttl INTEGER NOT NULL, CHECK(left_count BETWEEN 0 AND capacity));
    CREATE TABLE IF NOT EXISTS orders(
      id INTEGER PRIMARY KEY, show_id INTEGER NOT NULL REFERENCES shows,
      token TEXT NOT NULL, buyer TEXT NOT NULL, expires REAL NOT NULL,
      state TEXT NOT NULL CHECK(state IN ('HELD','PAID','EXPIRED')),
      UNIQUE(show_id,token));
    CREATE INDEX IF NOT EXISTS due ON orders(show_id,state,expires);
    CREATE TABLE IF NOT EXISTS receipts(
      ref TEXT NOT NULL PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES orders,
      result TEXT NOT NULL CHECK(result IN ('ACCEPTED','REFUND_PENDING')));
    CREATE UNIQUE INDEX IF NOT EXISTS one_payment ON receipts(order_id)
      WHERE result='ACCEPTED';
    CREATE TABLE IF NOT EXISTS refunds(
      ref TEXT NOT NULL PRIMARY KEY REFERENCES receipts,
      attempt INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'READY' CHECK(status IN ('READY','DONE','REVIEW')));
    CREATE INDEX IF NOT EXISTS scheduled ON refunds(due,ref) WHERE status='READY';
    CREATE TABLE IF NOT EXISTS reviews(
      ref TEXT NOT NULL REFERENCES refunds, attempt INTEGER NOT NULL,
      reason TEXT NOT NULL, reviewed REAL NOT NULL, PRIMARY KEY(ref,attempt));
    INSERT INTO refunds(ref) SELECT ref FROM receipts WHERE result='REFUND_PENDING'
      ON CONFLICT(ref) DO NOTHING;
    """)


@contextmanager
def transaction():
    # ponytail: SQLite serializes writers. Use row locks in PostgreSQL for parallel writes.
    with closing(connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        yield db


def one(db, sql, *args):
    row = db.execute(sql, args).fetchone()
    if row is None:
        raise HTTPException(404, "记录不存在")
    return dict(row)


def release(db, sid, now):
    n = db.execute("""UPDATE orders SET state='EXPIRED'
        WHERE show_id=? AND state='HELD' AND expires<=?""", (sid, now)).rowcount
    if n:
        db.execute("UPDATE shows SET left_count=left_count+? WHERE id=?", (n, sid))
    return n


class Show(BaseModel):
    capacity: int = Field(ge=1, le=10000, strict=True)
    ttl: int = Field(ge=1, le=3600, strict=True)


class Request(BaseModel):
    token: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    buyer: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")


class Payment(BaseModel):
    ref: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")


@app.get("/", include_in_schema=False)
def page():
    return FileResponse(ROOT / "index.html")


@app.post("/shows")
def create(body: Show):
    with transaction() as db:
        sid = db.execute("INSERT INTO shows(capacity,left_count,ttl) VALUES(?,?,?)",
                         (body.capacity, body.capacity, body.ttl)).lastrowid
        return {"id": sid}


@app.post("/shows/{sid}/orders")
def reserve(sid: int, body: Request):
    with transaction() as db:
        now = time.time()
        show = one(db, "SELECT ttl FROM shows WHERE id=?", sid)
        release(db, sid, now)
        old = db.execute("SELECT * FROM orders WHERE show_id=? AND token=?",
                         (sid, body.token)).fetchone()
        if old:
            if old["buyer"] != body.buyer:
                raise HTTPException(409, "同一请求号不能更换买家")
            return dict(old)
        updated = db.execute("""UPDATE shows SET left_count=left_count-1
                                WHERE id=? AND left_count>0""", (sid,))
        if not updated.rowcount:
            raise HTTPException(409, "售罄")
        oid = db.execute("""INSERT INTO orders(show_id,token,buyer,expires,state)
                            VALUES(?,?,?,?,'HELD')""",
                         (sid, body.token, body.buyer, now + show["ttl"])).lastrowid
        return one(db, "SELECT * FROM orders WHERE id=?", oid)


@app.post("/orders/{oid}/payments")
def pay(oid: int, body: Payment):
    with transaction() as db:
        now = time.time()
        old = db.execute("SELECT * FROM receipts WHERE ref=?", (body.ref,)).fetchone()
        if old:
            if old["order_id"] != oid:
                raise HTTPException(409, "流水已绑定其他订单")
            return dict(old)
        sid = one(db, "SELECT show_id FROM orders WHERE id=?", oid)["show_id"]
        release(db, sid, now)
        paid = db.execute("UPDATE orders SET state='PAID' WHERE id=? AND state='HELD'",
                          (oid,)).rowcount
        result = "ACCEPTED" if paid else "REFUND_PENDING"
        db.execute("INSERT INTO receipts VALUES(?,?,?)", (body.ref, oid, result))
        if not paid:
            db.execute("INSERT INTO refunds(ref) VALUES(?)", (body.ref,))
        return {"ref": body.ref, "order_id": oid, "result": result}


@app.post("/shows/{sid}/release")
def expire(sid: int):
    with transaction() as db:
        one(db, "SELECT id FROM shows WHERE id=?", sid)
        return {"released": release(db, sid, time.time())}


@app.get("/shows/{sid}")
def audit(sid: int):
    with closing(connect()) as db:
        db.execute("BEGIN")
        show = one(db, "SELECT * FROM shows WHERE id=?", sid)
        orders = [dict(r) for r in db.execute(
            "SELECT * FROM orders WHERE show_id=? ORDER BY id", (sid,))]
        receipts = [dict(r) for r in db.execute("""SELECT r.* FROM receipts r
            JOIN orders o ON o.id=r.order_id WHERE o.show_id=?""", (sid,))]
        active = sum(o["state"] != "EXPIRED" for o in orders)
        paid = {o["id"] for o in orders if o["state"] == "PAID"}
        accepted = {r["order_id"] for r in receipts if r["result"] == "ACCEPTED"}
        refunds = [dict(r) for r in db.execute("""SELECT f.* FROM refunds f
            JOIN receipts r USING(ref) JOIN orders o ON o.id=r.order_id WHERE o.show_id=?""",(sid,))]
        reviews = [dict(r) for r in db.execute("""SELECT v.* FROM reviews v
            JOIN receipts r USING(ref) JOIN orders o ON o.id=r.order_id
            WHERE o.show_id=? ORDER BY reviewed DESC""",(sid,))]
        return {**show, "orders": orders, "receipts": receipts, "refunds": refunds,"reviews":reviews,
                "inventory_ok": active + show["left_count"] == show["capacity"],
                "payments_ok": paid == accepted}



class Step(BaseModel):
    mode: str = Field(default="ok", pattern="^(ok|timeout|lost_ack)$")


class Review(BaseModel):
    attempt: int = Field(ge=1, strict=True)
    reason: str = Field(min_length=3, max_length=160)


@app.post("/refunds/{ref}/retry")
def retry(ref: str, body: Review):
    reason = body.reason.strip()
    if len(reason) < 3:
        raise HTTPException(422, "请填写复核依据")
    with transaction() as db:
        row = one(db,"SELECT status,attempt FROM refunds WHERE ref=?",ref)
        prior = db.execute("SELECT reason FROM reviews WHERE ref=? AND attempt=?",
                           (ref,body.attempt)).fetchone()
        if prior is not None:
            if prior["reason"] != reason:
                raise HTTPException(409, "该版本已有不同的复核依据，请核对原记录")
            return {"replayed": True}
        if row["status"] != "REVIEW" or row["attempt"] != body.attempt:
            raise HTTPException(409, "任务状态或版本已变化")
        db.execute("INSERT INTO reviews VALUES(?,?,?,?)",(ref,body.attempt,reason,time.time()))
        db.execute("UPDATE refunds SET status='READY',due=0 WHERE ref=?",(ref,))
        return {"replayed": False}


def deliver(mode="ok"):
    with transaction() as db:
        now = time.time()
        job = db.execute("""SELECT ref,attempt FROM refunds WHERE status='READY'
                         AND due<=? ORDER BY due,ref LIMIT 1""", (now,)).fetchone()
        if not job:
            return {"result": "idle"}
        ref, attempt = job["ref"], job["attempt"] + 1
        # A new attempt fences off late replies from the previous lease holder.
        db.execute("UPDATE refunds SET due=?,attempt=? WHERE ref=?", (now+5, attempt, ref))

    try:
        if mode == "timeout":
            raise TimeoutError
        applied = settlement.refund(DB, ref)
        if mode == "lost_ack":
            return {"ref": ref, "result": "lost_ack", "applied": applied}
    except (TimeoutError, sqlite3.OperationalError):
        with closing(connect()) as conn:
            previous = conn.execute("SELECT COALESCE(MAX(attempt),0) FROM reviews WHERE ref=?",(ref,)).fetchone()[0]
        cycle = max(1, attempt - previous)
        status = "REVIEW" if cycle >= 3 else "READY"
        due = time.time() + 2 ** min(cycle, 3)
        applied = None
    else:
        status, due = "DONE", 0
    with transaction() as db:
        changed = db.execute("""UPDATE refunds SET status=?,due=?
            WHERE ref=? AND attempt=? AND status='READY'""", (status,due,ref,attempt)).rowcount
    return {"ref": ref, "result": status if changed else "stale", "applied": applied}


@app.post("/refunds/step")
def step(body: Step):
    return deliver(body.mode)


@app.get("/refunds/{ref}/diagnosis")
def diagnose(ref: str):
    with closing(connect()) as db:
        job = db.execute("SELECT status,attempt FROM refunds WHERE ref=?", (ref,)).fetchone()
    try:
        settled = settlement.is_settled(DB, ref)
    except (OSError, sqlite3.Error) as exc:
        raise HTTPException(503, "Channel ledger unavailable") from exc
    if not job and not settled:
        raise HTTPException(404, "Refund not found")
    status, attempt = job if job else (None, None)
    if status == "DONE":
        diagnosis = "matched" if settled else "missing"
    elif settled:
        diagnosis = "unconfirmed" if job else "unknown"
    else:
        diagnosis = "review" if status == "REVIEW" else "waiting"
    return dict(ref=ref, status=status, attempt=attempt, settled=settled, diagnosis=diagnosis)


@app.get("/reconcile")
def reconcile():
    # Independent snapshots: concurrent writes can cause transient differences.
    with closing(connect()) as db:
        local = dict(db.execute("SELECT ref,status FROM refunds"))
    remote = settlement.statement(DB)
    return {"local_count": len(local), "channel_count": len(remote),
            **settlement.compare(local, remote)}


if __name__ == "__main__":
    print("Refund worker running. Ctrl+C to stop.", flush=True)
    while True:
        if deliver()["result"] == "idle":
            time.sleep(.5)
