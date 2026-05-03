"""SQLite-backed durable queue + link-code store.

Two tables:
  messages_queue — every inbound Telegram update goes here on receive. Drained
                   by the background worker into Neo4j. Rows are kept until
                   they're processed; processed rows hang around for 7 days
                   so an operator can inspect them, then get garbage-collected.
  link_codes     — one-time codes minted on `/start`. Auth redeems them via
                   the internal API to bind telegram_id ↔ auth user.

We use plain sqlite3 (stdlib) rather than SQLAlchemy because the schema is
trivial, the access pattern is single-writer / single-reader within the same
process, and it keeps the dependency tree small.

WAL mode is on so the worker thread can read while the receiver writes.
"""
from __future__ import annotations

import json
import secrets
import sqlite3
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

from .config import settings


# --- connection management --------------------------------------------------

# We open one connection per thread. Telegram's polling loop runs in the
# asyncio main loop; the worker runs in a separate task on the same loop;
# FastAPI request handlers run on threadpool. Sharing one Connection across
# threads requires `check_same_thread=False` AND careful locking — easier to
# just open per-thread connections via threading.local.
_local = threading.local()
_init_lock = threading.Lock()
_initialized = False


def _connect() -> sqlite3.Connection:
    cfg = settings()
    path = cfg.db_path
    if path != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(
        path,
        check_same_thread=False,
        isolation_level=None,  # autocommit; we manage transactions explicitly
        timeout=30.0,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _conn() -> sqlite3.Connection:
    c = getattr(_local, "conn", None)
    if c is None:
        c = _connect()
        _local.conn = c
    return c


@contextmanager
def _tx() -> Iterator[sqlite3.Connection]:
    c = _conn()
    c.execute("BEGIN IMMEDIATE;")
    try:
        yield c
        c.execute("COMMIT;")
    except Exception:
        c.execute("ROLLBACK;")
        raise


SCHEMA = """
CREATE TABLE IF NOT EXISTS messages_queue (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    kind            TEXT    NOT NULL,            -- 'message' | 'edited_message'
    payload         TEXT    NOT NULL,            -- JSON of the Telegram Update.message dict
    received_at     TEXT    NOT NULL,            -- ISO8601 UTC
    processed_at    TEXT,                        -- NULL until worker writes to Neo4j
    attempts        INTEGER NOT NULL DEFAULT 0,
    last_error      TEXT
);
CREATE INDEX IF NOT EXISTS ix_messages_queue_pending
    ON messages_queue (processed_at, id) WHERE processed_at IS NULL;

CREATE TABLE IF NOT EXISTS link_codes (
    code            TEXT    PRIMARY KEY,
    telegram_id     INTEGER NOT NULL,
    username        TEXT,
    first_name      TEXT,
    last_name       TEXT,
    created_at      TEXT    NOT NULL,
    expires_at      TEXT    NOT NULL,
    redeemed_at     TEXT,
    redeemed_by_auth_user_id INTEGER
);
CREATE INDEX IF NOT EXISTS ix_link_codes_telegram_id
    ON link_codes (telegram_id);
"""


def init() -> None:
    """Idempotent. Safe to call from every process startup."""
    global _initialized
    with _init_lock:
        if _initialized:
            return
        c = _conn()
        c.executescript(SCHEMA)
        _initialized = True


# --- queue ------------------------------------------------------------------

@dataclass
class QueuedMessage:
    id: int
    kind: str
    payload: dict[str, Any]
    received_at: datetime
    attempts: int


def _utcnow_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def _parse_iso(s: str) -> datetime:
    return datetime.fromisoformat(s)


def enqueue_message(kind: str, payload: dict[str, Any]) -> int:
    """Insert a Telegram update payload onto the queue. Returns the row id."""
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=str)
    with _tx() as c:
        cur = c.execute(
            "INSERT INTO messages_queue (kind, payload, received_at) VALUES (?, ?, ?);",
            (kind, body, _utcnow_iso()),
        )
        return int(cur.lastrowid)


def claim_pending(limit: int) -> list[QueuedMessage]:
    """Return up to `limit` un-processed rows ordered by id ASC.

    We don't lock or move them aside — the worker is single-threaded, so as
    long as it's the only caller, ORDER BY id is sufficient. If we ever
    parallelize, swap this for a SELECT … FOR UPDATE-equivalent (i.e. flip
    a `claimed_by` column inside a tx).
    """
    cfg = settings()
    rows = _conn().execute(
        "SELECT id, kind, payload, received_at, attempts FROM messages_queue "
        "WHERE processed_at IS NULL AND attempts < ? "
        "ORDER BY id ASC LIMIT ?;",
        (cfg.worker_max_attempts, limit),
    ).fetchall()
    return [
        QueuedMessage(
            id=r["id"],
            kind=r["kind"],
            payload=json.loads(r["payload"]),
            received_at=_parse_iso(r["received_at"]),
            attempts=r["attempts"],
        )
        for r in rows
    ]


def mark_processed(row_id: int) -> None:
    with _tx() as c:
        c.execute(
            "UPDATE messages_queue SET processed_at = ?, last_error = NULL WHERE id = ?;",
            (_utcnow_iso(), row_id),
        )


def mark_failed(row_id: int, error: str) -> None:
    """Increment attempts; leave processed_at NULL so the worker retries until
    it hits worker_max_attempts."""
    with _tx() as c:
        c.execute(
            "UPDATE messages_queue SET attempts = attempts + 1, last_error = ? WHERE id = ?;",
            (error[:1000], row_id),
        )


def gc_processed(older_than: timedelta = timedelta(days=7)) -> int:
    """Drop processed rows older than `older_than`. Returns the row count."""
    cutoff = (datetime.now(tz=timezone.utc) - older_than).isoformat()
    with _tx() as c:
        cur = c.execute(
            "DELETE FROM messages_queue WHERE processed_at IS NOT NULL AND processed_at < ?;",
            (cutoff,),
        )
        return cur.rowcount or 0


def queue_stats() -> dict[str, int]:
    """For /healthz and /status visibility."""
    c = _conn()
    pending = c.execute("SELECT COUNT(*) AS n FROM messages_queue WHERE processed_at IS NULL;").fetchone()["n"]
    failing = c.execute(
        "SELECT COUNT(*) AS n FROM messages_queue WHERE processed_at IS NULL AND attempts > 0;"
    ).fetchone()["n"]
    abandoned = c.execute(
        "SELECT COUNT(*) AS n FROM messages_queue WHERE processed_at IS NULL AND attempts >= ?;",
        (settings().worker_max_attempts,),
    ).fetchone()["n"]
    return {"pending": pending, "failing": failing, "abandoned": abandoned}


# --- link codes -------------------------------------------------------------

@dataclass
class LinkCode:
    code: str
    telegram_id: int
    username: str
    first_name: str
    last_name: str
    expires_at: datetime


def mint_link_code(
    telegram_id: int, *, username: str = "", first_name: str = "", last_name: str = ""
) -> LinkCode:
    """Create a fresh one-time code for binding this telegram user."""
    cfg = settings()
    code = secrets.token_urlsafe(24)
    now = datetime.now(tz=timezone.utc)
    exp = now + timedelta(seconds=cfg.link_code_ttl_seconds)
    with _tx() as c:
        c.execute(
            "INSERT INTO link_codes (code, telegram_id, username, first_name, last_name, "
            "created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?);",
            (code, telegram_id, username, first_name, last_name, now.isoformat(), exp.isoformat()),
        )
    return LinkCode(
        code=code,
        telegram_id=telegram_id,
        username=username,
        first_name=first_name,
        last_name=last_name,
        expires_at=exp,
    )


def redeem_link_code(code: str, *, auth_user_id: int) -> LinkCode | None:
    """Look up + consume a code. Returns None if missing, expired, or already
    redeemed. Idempotent retries by the same auth_user_id return the row.
    """
    row = _conn().execute(
        "SELECT code, telegram_id, username, first_name, last_name, expires_at, "
        "redeemed_at, redeemed_by_auth_user_id FROM link_codes WHERE code = ?;",
        (code,),
    ).fetchone()
    if row is None:
        return None
    expires_at = _parse_iso(row["expires_at"])
    if datetime.now(tz=timezone.utc) >= expires_at:
        return None
    if row["redeemed_at"] is not None:
        # Allow the same caller to redeem again (idempotent), but reject
        # anyone else.
        if row["redeemed_by_auth_user_id"] != auth_user_id:
            return None
    else:
        with _tx() as c:
            c.execute(
                "UPDATE link_codes SET redeemed_at = ?, redeemed_by_auth_user_id = ? "
                "WHERE code = ? AND redeemed_at IS NULL;",
                (_utcnow_iso(), auth_user_id, code),
            )
    return LinkCode(
        code=row["code"],
        telegram_id=int(row["telegram_id"]),
        username=row["username"] or "",
        first_name=row["first_name"] or "",
        last_name=row["last_name"] or "",
        expires_at=expires_at,
    )


def gc_link_codes() -> int:
    """Drop expired and old-redeemed codes."""
    now = datetime.now(tz=timezone.utc)
    keep_redeemed_until = (now - timedelta(days=1)).isoformat()
    with _tx() as c:
        cur = c.execute(
            "DELETE FROM link_codes WHERE expires_at < ? "
            "OR (redeemed_at IS NOT NULL AND redeemed_at < ?);",
            (now.isoformat(), keep_redeemed_until),
        )
        return cur.rowcount or 0
