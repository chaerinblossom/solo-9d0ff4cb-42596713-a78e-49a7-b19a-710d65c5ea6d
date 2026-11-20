"""Master (primary) authoritative node for the lab.test zone.

Publishes the full set of A records over HTTP (manageable via /docs):
- every publish (single upsert/delete or bulk replace) runs in one SQLite
  transaction that also bumps an incrementing SOA serial and stores an
  immutable, checksummed snapshot of the whole zone;
- slaves pull /zone/snapshot and apply it atomically;
- /zone/snapshot?serial=N serves older versions (kept up to KEEP_VERSIONS)
  so late/arbitrary pulls can be exercised;
- DHCP lease notifications (/leases/notify) register or renew temporary
  instrument names. Each name has a monotonically increasing revision and an
  expiry time; stale, duplicate and already-expired notifications are ignored.
  A valid notification only publishes a new zone version when it actually
  changes the A record. Lease-owned records are removed once their lease
  expires, by a periodic sweep and again on startup.
- records written through PUT /records/{name} or POST /records/bulk are manual:
  a valid lease notification for such a name records its revision but never
  overwrites the record, and cleanup never removes it;
- /debug/snapshot/truncated, /debug/snapshot/corrupt and
  /debug/lease/fail-next-write exist only to let tests simulate failures.
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import os
import re
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, closing
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

ZONE = "lab.test"
DB_PATH = os.environ.get("MASTER_DB", "/data/master.db")
DEFAULT_TTL = 300
KEEP_VERSIONS = int(os.environ.get("KEEP_VERSIONS", "100"))
LEASE_RECORD_TTL = int(os.environ.get("LEASE_RECORD_TTL", "30"))
# Periodic expiry sweep interval (seconds). 0 disables the timer; the startup
# sweep and POST /leases/cleanup still run.
LEASE_CLEANUP_INTERVAL = float(os.environ.get("LEASE_CLEANUP_INTERVAL", "5"))

SOA_TEMPLATE = {
    "mname": "ns1.lab.test.",
    "rname": "hostmaster.lab.test.",
    "refresh": 7200,
    "retry": 3600,
    "expire": 1209600,
    "minimum": 300,
}

_LABEL_RE = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")

# Serializes publishes inside this process; SQLite serializes across processes.
_publish_lock = threading.Lock()


# --------------------------------------------------------------------------
# storage
# --------------------------------------------------------------------------

def connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


def init_db() -> None:
    directory = os.path.dirname(DB_PATH)
    if directory:
        os.makedirs(directory, exist_ok=True)
    with closing(connect()) as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS records(
                name TEXT PRIMARY KEY,
                ip   TEXT NOT NULL,
                ttl  INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS meta(
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS versions(
                serial     INTEGER PRIMARY KEY,
                snapshot   TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            """
        )
        columns = {r["name"] for r in conn.execute("PRAGMA table_info(records)")}
        if "source" not in columns:
            # Pre-lease databases only ever contained manually managed records.
            conn.execute(
                "ALTER TABLE records ADD COLUMN source TEXT NOT NULL DEFAULT 'manual'"
            )
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS leases(
                name       TEXT PRIMARY KEY,
                ip         TEXT NOT NULL,
                revision   INTEGER NOT NULL,
                expires_at REAL NOT NULL
            );
            """
        )
        row = conn.execute("SELECT value FROM meta WHERE key='serial'").fetchone()
        if row is None:
            # Version 1: the empty zone, so a serial always exists.
            conn.execute("INSERT INTO meta(key, value) VALUES('serial', '1')")
            snap = _snapshot_json(1, [])
            conn.execute(
                "INSERT INTO versions(serial, snapshot, created_at) VALUES (1, ?, ?)",
                (json.dumps(snap), time.time()),
            )
        conn.commit()


def _records(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        "SELECT name, ip, ttl, source FROM records ORDER BY name"
    ).fetchall()
    return [dict(r) for r in rows]


def _current_serial(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT value FROM meta WHERE key='serial'").fetchone()["value"])


def _snapshot_json(serial: int, records: list[dict]) -> dict:
    # Snapshots carry only name/ip/ttl: lease bookkeeping stays on the master.
    payload = {
        "zone": ZONE,
        "serial": serial,
        "soa": {**SOA_TEMPLATE, "serial": serial},
        "records": [
            {"name": r["name"], "ip": r["ip"], "ttl": int(r["ttl"])} for r in records
        ],
    }
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
    return {**payload, "sha256": digest}


def _publish_locked(conn: sqlite3.Connection) -> dict:
    """Bump the serial and store an immutable snapshot of the current records.

    Must be called inside conn's transaction, with _publish_lock held.
    """
    serial = _current_serial(conn) + 1
    snap = _snapshot_json(serial, _records(conn))
    conn.execute("UPDATE meta SET value=? WHERE key='serial'", (str(serial),))
    conn.execute(
        "INSERT INTO versions(serial, snapshot, created_at) VALUES (?, ?, ?)",
        (serial, json.dumps(snap), time.time()),
    )
    conn.execute(
        "DELETE FROM versions WHERE serial NOT IN "
        "(SELECT serial FROM versions ORDER BY serial DESC LIMIT ?)",
        (KEEP_VERSIONS,),
    )
    return snap


# --------------------------------------------------------------------------
# validation
# --------------------------------------------------------------------------

def normalize_name(name: str) -> str:
    n = name.strip().rstrip(".").lower()
    if not n:
        raise HTTPException(400, "empty name")
    if n != ZONE and not n.endswith("." + ZONE):
        raise HTTPException(400, f"name {n!r} is outside zone {ZONE}")
    for label in n.split("."):
        if not _LABEL_RE.match(label):
            raise HTTPException(400, f"bad label {label!r} in name {n!r}")
    return n


def validate_ip(ip: str) -> str:
    try:
        return str(ipaddress.IPv4Address(ip.strip()))
    except ValueError:
        raise HTTPException(400, f"invalid IPv4 address {ip!r}")


def validate_ttl(ttl: int) -> int:
    if not (0 <= ttl <= 2**31 - 1):
        raise HTTPException(400, f"ttl {ttl} out of range")
    return ttl


# --------------------------------------------------------------------------
# API
# --------------------------------------------------------------------------

class RecordPut(BaseModel):
    ip: str
    ttl: int = Field(DEFAULT_TTL, ge=0, le=2**31 - 1)


class RecordIn(BaseModel):
    name: str
    ip: str
    ttl: int = Field(DEFAULT_TTL, ge=0, le=2**31 - 1)


class BulkReplace(BaseModel):
    records: list[RecordIn]


class LeaseNotice(BaseModel):
    """A DHCP lease notification.

    `revision` must increase per name; `expires_at` is a Unix timestamp
    (seconds) or an ISO-8601 string.
    """

    model_config = ConfigDict(json_schema_extra={"example": {
        "name": "scope1.lab.test",
        "ip": "10.20.0.11",
        "revision": 1,
        "expires_at": 1893456000,
    }})

    name: str
    ip: str
    revision: int = Field(ge=0)
    expires_at: float | str


def _parse_expires_at(value: float | str) -> float:
    if isinstance(value, (int, float)):
        ts = float(value)
    else:
        try:
            ts = float(value)
        except ValueError:
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            try:
                dt = datetime.fromisoformat(text)
            except ValueError:
                raise HTTPException(400, f"invalid expires_at {value!r}")
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            ts = dt.timestamp()
    if not (ts == ts and abs(ts) != float("inf")):  # NaN / inf
        raise HTTPException(400, f"invalid expires_at {value!r}")
    return ts


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    # Leases that expired while the process was down are cleaned up first.
    await asyncio.to_thread(sweep_expired_leases)
    sweeper = None
    if LEASE_CLEANUP_INTERVAL > 0:
        sweeper = asyncio.create_task(_cleanup_loop())
    try:
        yield
    finally:
        if sweeper is not None:
            sweeper.cancel()


async def _cleanup_loop() -> None:
    while True:
        await asyncio.sleep(LEASE_CLEANUP_INTERVAL)
        try:
            await asyncio.to_thread(sweep_expired_leases)
        except Exception:
            # A failed sweep keeps the old state; the next tick retries.
            pass


app = FastAPI(
    title="lab.test DNS master",
    description="Publishes the full A-record set of lab.test with an "
    "incrementing SOA serial; slaves pull /zone/snapshot. DHCP lease "
    "notifications register or renew temporary names via /leases/notify.",
    version="1.1.0",
    lifespan=lifespan,
)


@app.get("/")
def root() -> dict:
    with closing(connect()) as conn:
        serial = _current_serial(conn)
    return {"service": "dns-master", "zone": ZONE, "serial": serial}


@app.get("/records")
def list_records() -> dict:
    with closing(connect()) as conn:
        return {"serial": _current_serial(conn), "records": _records(conn)}


@app.put("/records/{name}")
def put_record(name: str, body: RecordPut) -> dict:
    """Create or update one A record and publish a new zone version.

    The record becomes manually maintained: later lease notifications for the
    same name only record their revision, and lease cleanup will not remove it.
    """
    n = normalize_name(name)
    ip = validate_ip(body.ip)
    ttl = validate_ttl(body.ttl)
    with _publish_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            "INSERT INTO records(name, ip, ttl, source) VALUES (?, ?, ?, 'manual') "
            "ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, ttl=excluded.ttl, "
            "source='manual'",
            (n, ip, ttl),
        )
        snap = _publish_locked(conn)
        conn.commit()
    return {"serial": snap["serial"], "record": {"name": n, "ip": ip, "ttl": ttl}}


@app.delete("/records/{name}")
def delete_record(name: str) -> dict:
    """Delete one A record and publish a new zone version."""
    n = normalize_name(name)
    with _publish_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute("DELETE FROM records WHERE name=?", (n,))
        if cur.rowcount == 0:
            conn.rollback()
            raise HTTPException(404, f"no such record {n!r}")
        snap = _publish_locked(conn)
        conn.commit()
    return {"serial": snap["serial"], "deleted": n}


@app.post("/records/bulk")
def bulk_replace(body: BulkReplace) -> dict:
    """Atomically replace the whole A-record set (one new zone version).

    Every record in the batch is manually maintained; lease cleanup never
    removes them.
    """
    items: list[tuple[str, str, int]] = []
    seen: set[str] = set()
    for r in body.records:
        n = normalize_name(r.name)
        if n in seen:
            raise HTTPException(400, f"duplicate name {n!r} in bulk request")
        seen.add(n)
        items.append((n, validate_ip(r.ip), validate_ttl(r.ttl)))
    with _publish_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("DELETE FROM records")
        conn.executemany(
            "INSERT INTO records(name, ip, ttl, source) VALUES (?, ?, ?, 'manual')",
            items,
        )
        snap = _publish_locked(conn)
        conn.commit()
    return {"serial": snap["serial"], "records": len(items)}


# --------------------------------------------------------------------------
# DHCP lease notifications
# --------------------------------------------------------------------------

def _lease_row(conn: sqlite3.Connection, name: str) -> Optional[sqlite3.Row]:
    return conn.execute("SELECT * FROM leases WHERE name=?", (name,)).fetchone()


@app.post("/leases/notify")
def lease_notify(body: LeaseNotice) -> dict:
    """Register or renew a lease.

    Ignored (accepted=false, no state change) when the notification is stale
    (revision <= the recorded one), a duplicate, or already expired. A valid
    notification for a manually maintained record only advances the revision.
    A new zone version is published only when the A record actually changes.
    """
    n = normalize_name(body.name)
    ip = validate_ip(body.ip)
    expires_at = _parse_expires_at(body.expires_at)

    with _publish_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        if expires_at <= time.time():
            # Checked under the write lock: a notification that waited behind a
            # cleanup is judged by the clock at the moment it can take effect.
            conn.rollback()
            return {
                "accepted": False,
                "reason": "expired",
                "name": n,
                "revision": body.revision,
                "expires_at": expires_at,
                "published": False,
            }
        lease = _lease_row(conn, n)
        if lease is not None and body.revision <= int(lease["revision"]):
            conn.rollback()
            return {
                "accepted": False,
                "reason": (
                    "duplicate" if body.revision == int(lease["revision"]) else "stale"
                ),
                "name": n,
                "revision": body.revision,
                "recorded_revision": int(lease["revision"]),
                "published": False,
            }

        record = conn.execute(
            "SELECT ip, ttl, source FROM records WHERE name=?", (n,)
        ).fetchone()
        if record is not None and record["source"] != "lease":
            # Manually maintained: only the revision is recorded, never applied.
            # A new lease row stores revision only; for an old lease row keep
            # its existing IP/expiry so a stale manual lease cannot resurrect
            # anything.
            if lease is None:
                conn.execute(
                    "INSERT INTO leases(name, ip, revision, expires_at) "
                    "VALUES (?, ?, ?, ?)",
                    (n, record["ip"], body.revision, expires_at),
                )
            else:
                conn.execute(
                    "UPDATE leases SET revision=? WHERE name=?",
                    (body.revision, n),
                )
            conn.commit()
            return {
                "accepted": True,
                "action": "revision_only",
                "reason": "manual record is left untouched",
                "name": n,
                "revision": body.revision,
                "expires_at": expires_at,
                "published": False,
                "serial": _current_serial(conn),
            }

        conn.execute(
            "INSERT INTO leases(name, ip, revision, expires_at) VALUES (?, ?, ?, ?) "
            "ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, "
            "revision=excluded.revision, expires_at=excluded.expires_at",
            (n, ip, body.revision, expires_at),
        )
        changed = (
            record is None
            or record["ip"] != ip
            or int(record["ttl"]) != LEASE_RECORD_TTL
        )
        if changed:
            conn.execute(
                "INSERT INTO records(name, ip, ttl, source) VALUES (?, ?, ?, 'lease') "
                "ON CONFLICT(name) DO UPDATE SET ip=excluded.ip, ttl=excluded.ttl, "
                "source='lease'",
                (n, ip, LEASE_RECORD_TTL),
            )
            _inject_write_failure_if_armed()
            snap = _publish_locked(conn)
            conn.commit()
            return {
                "accepted": True,
                "action": "registered" if record is None else "updated",
                "name": n,
                "ip": ip,
                "revision": body.revision,
                "expires_at": expires_at,
                "published": True,
                "serial": snap["serial"],
            }
        conn.commit()
        return {
            "accepted": True,
            "action": "renewed",
            "reason": "A record unchanged; revision and expiry advanced",
            "name": n,
            "ip": ip,
            "revision": body.revision,
            "expires_at": expires_at,
            "published": False,
            "serial": _current_serial(conn),
        }


@app.get("/leases")
def list_leases() -> dict:
    """Lease bookkeeping (expired rows remain as revision watermarks)."""
    now = time.time()
    with closing(connect()) as conn:
        rows = conn.execute("SELECT * FROM leases ORDER BY name").fetchall()
        records = {
            r["name"]: r
            for r in conn.execute("SELECT name, ip, ttl, source FROM records")
        }
    return {
        "now": now,
        "leases": [
            {
                "name": r["name"],
                "ip": r["ip"],
                "revision": int(r["revision"]),
                "expires_at": float(r["expires_at"]),
                "expired": float(r["expires_at"]) <= now,
                "record": (
                    {
                        "ip": records[r["name"]]["ip"],
                        "ttl": int(records[r["name"]]["ttl"]),
                        "source": records[r["name"]]["source"],
                    }
                    if r["name"] in records
                    else None
                ),
            }
            for r in rows
        ],
    }


def sweep_expired_leases() -> dict:
    """Remove A records whose lease is still expired, publishing if changed.

    Runs in one transaction under the publish lock, so a renewal that lands
    first updates expires_at and the record survives. Manually maintained
    records are never removed.
    """
    now = time.time()
    with _publish_lock, closing(connect()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        # Evaluate expiry inside the write transaction: a renewal that commits
        # first has already moved expires_at and its record must survive.
        expired = [
            r["name"]
            for r in conn.execute(
                "SELECT l.name FROM leases l JOIN records r ON r.name = l.name "
                "WHERE r.source = 'lease' AND l.expires_at <= ? ORDER BY l.name",
                (now,),
            ).fetchall()
        ]
        if not expired:
            conn.rollback()
            return {"removed": [], "published": False, "serial": _current_serial(conn)}
        conn.executemany("DELETE FROM records WHERE name=?", [(n,) for n in expired])
        _inject_write_failure_if_armed()
        snap = _publish_locked(conn)
        conn.commit()
    return {"removed": expired, "published": True, "serial": snap["serial"]}


@app.post("/leases/cleanup")
def lease_cleanup() -> dict:
    """Run the expiry sweep now (also runs periodically and at startup)."""
    return sweep_expired_leases()


@app.get("/zone/serial")
def zone_serial() -> dict:
    """The currently published SOA serial."""
    with closing(connect()) as conn:
        return {"serial": _current_serial(conn)}


@app.get("/zone/versions")
def zone_versions() -> dict:
    with closing(connect()) as conn:
        rows = conn.execute("SELECT serial FROM versions ORDER BY serial").fetchall()
    return {"serials": [r["serial"] for r in rows]}


@app.get("/zone/snapshot")
def zone_snapshot(serial: Optional[int] = None) -> dict:
    """Full zone snapshot: latest version, or a specific kept version."""
    with closing(connect()) as conn:
        if serial is None:
            row = conn.execute(
                "SELECT snapshot FROM versions ORDER BY serial DESC LIMIT 1"
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT snapshot FROM versions WHERE serial=?", (serial,)
            ).fetchone()
    if row is None:
        raise HTTPException(
            404, "no such serial" if serial is not None else "no version published yet"
        )
    return json.loads(row["snapshot"])


# --------------------------------------------------------------------------
# test-only fault injection
# --------------------------------------------------------------------------

_fail_next_write = 0


def _inject_write_failure_if_armed() -> None:
    """Raise after in-transaction writes to prove the transaction rolls back."""
    global _fail_next_write
    if _fail_next_write > 0:
        _fail_next_write -= 1
        raise sqlite3.OperationalError("injected write failure")


@app.post("/debug/lease/fail-next-write")
def debug_fail_next_write() -> dict:
    """Make the next lease write transaction fail before it publishes."""
    global _fail_next_write
    with _publish_lock:
        _fail_next_write += 1
    return {"armed": _fail_next_write}

def _latest_snapshot_bytes() -> bytes:
    with closing(connect()) as conn:
        row = conn.execute(
            "SELECT snapshot FROM versions ORDER BY serial DESC LIMIT 1"
        ).fetchone()
    if row is None:
        raise HTTPException(404, "no version published yet")
    return row["snapshot"].encode()


@app.get("/debug/snapshot/truncated")
def debug_truncated() -> StreamingResponse:
    """Drops the connection in the middle of the body (simulates断流)."""
    raw = _latest_snapshot_bytes()
    half = raw[: max(1, len(raw) // 2)]

    def gen():
        yield half
        raise RuntimeError("simulated upstream disconnect")

    return StreamingResponse(gen(), media_type="application/json")


@app.get("/debug/snapshot/corrupt")
def debug_corrupt() -> dict:
    """Returns a syntactically valid snapshot with a wrong checksum."""
    snap = json.loads(_latest_snapshot_bytes())
    snap["sha256"] = "0" * 64
    return snap
