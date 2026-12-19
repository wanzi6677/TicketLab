"""Independent simulated refund channel. Only opaque reference IDs cross the boundary."""
import sqlite3
from contextlib import closing
from pathlib import Path


def channel(path):
    db = sqlite3.connect(path + ".channel.db", timeout=10)
    db.execute("CREATE TABLE IF NOT EXISTS settled(ref TEXT NOT NULL PRIMARY KEY)")
    return db


def refund(path, ref):
    with closing(channel(path)) as db, db:
        # A second delivery returns success but cannot apply the effect twice.
        return db.execute("INSERT INTO settled VALUES(?) ON CONFLICT(ref) DO NOTHING",
                          (ref,)).rowcount


def is_settled(path, ref):
    ledger = Path(path + ".channel.db")
    try:
        ledger.stat()
    except FileNotFoundError:
        return False  # The simulator creates the ledger on first use.
    with closing(sqlite3.connect(ledger.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        return db.execute("SELECT 1 FROM settled WHERE ref=?", (ref,)).fetchone() is not None


def statement(path):
    with closing(channel(path)) as db:
        return {r[0] for r in db.execute("SELECT ref FROM settled")}


def compare(local, remote):
    done = {ref for ref, status in local.items() if status == "DONE"}
    return {"unconfirmed": sorted((remote & local.keys()) - done),
            "missing": sorted(done - remote),
            "unknown": sorted(remote - local.keys()),
            "waiting": sorted(local.keys() - remote - done)}
