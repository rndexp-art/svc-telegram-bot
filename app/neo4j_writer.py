"""Cypher writer that turns a Telegram update into the graph schema documented
in AGENTS.md.

Two write paths, picked by `extracted.is_edit`:

  - **new message**: MERGE the note keyed on (provider, chat, external_id) so
    a duplicate delivery (e.g. retry) doesn't create two nodes. ON CREATE
    fills in content / timestamps / meta; ON MATCH leaves them alone.
  - **edited_message**: CREATE a fresh note (unique note_id) and MERGE an
    `:overrides` edge to the most recent existing note with the same
    (provider, chat, external_id), so the edit history is a chain.

All other nodes (provider, source, identity, agent) and all relationships are
MERGEd, so the writer is idempotent for them.

Replies whose target hasn't been seen yet are skipped (no edge is created).
The bot processes messages in arrival order, so this only matters for
out-of-order delivery — a rare case where dropping the edge is preferable to
inventing a placeholder we'd then have to reconcile.
"""
from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from neo4j import GraphDatabase, Driver

from .config import settings


log = logging.getLogger(__name__)


# --- driver lifecycle -------------------------------------------------------

_driver: Driver | None = None


def init() -> None:
    global _driver
    if _driver is not None:
        return
    cfg = settings()
    _driver = GraphDatabase.driver(
        cfg.neo4j_uri,
        auth=(cfg.neo4j_user, cfg.neo4j_password),
        max_connection_pool_size=4,
    )
    # Verify auth + reachability up front so a bad password fails loud at
    # startup rather than at first message.
    _driver.verify_connectivity()


def close() -> None:
    global _driver
    if _driver is not None:
        _driver.close()
        _driver = None


def driver() -> Driver:
    if _driver is None:
        raise RuntimeError("neo4j_writer.init() not called")
    return _driver


# --- one-time constraints ---------------------------------------------------

_CONSTRAINTS = [
    "CREATE CONSTRAINT note_id IF NOT EXISTS "
    "FOR (n:note) REQUIRE n.note_id IS UNIQUE",
    "CREATE CONSTRAINT note_external_pk IF NOT EXISTS "
    "FOR (n:note) REQUIRE (n.provider_name, n.external_chat_id, n.external_id) IS UNIQUE",
    "CREATE CONSTRAINT provider_name IF NOT EXISTS "
    "FOR (p:provider) REQUIRE p.name IS UNIQUE",
    "CREATE CONSTRAINT agent_auth_user_id IF NOT EXISTS "
    "FOR (a:agent) REQUIRE a.auth_user_id IS UNIQUE",
    "CREATE CONSTRAINT source_pk IF NOT EXISTS "
    "FOR (s:source) REQUIRE (s.provider_name, s.external_id) IS UNIQUE",
    "CREATE CONSTRAINT identity_pk IF NOT EXISTS "
    "FOR (i:identity) REQUIRE (i.provider_name, i.external_id) IS UNIQUE",
]


def ensure_schema() -> None:
    """Create the constraints if missing. Run once on startup.

    Note: the (provider_name, external_chat_id, external_id) uniqueness on
    `:note` rules out duplicate canonical notes per Telegram message id, but
    does NOT prevent multiple `:overrides` versions: edit revisions get fresh
    `external_id` values keyed by a `(message_id, edit_seq)` tuple — see
    `_make_edit_external_id` below.
    """
    with driver().session() as s:
        for c in _CONSTRAINTS:
            s.run(c)


# --- payload extraction -----------------------------------------------------

@dataclass
class ExtractedMessage:
    """Normalized view of a Telegram message we care about."""
    chat_id: int
    chat_type: str          # 'private' | 'group' | 'supergroup' | 'channel'
    chat_title: str
    message_id: int          # Telegram's message id, unique per chat
    sent_at: datetime        # Telegram's `date` for new messages, `edit_date` for edits
    content: str             # text or caption; "" if the message has neither
    meta: dict[str, Any]     # the rest of the payload (file_ids, entities, ...)
    from_user_id: int        # 0 if sender is anonymous (channel posts)
    from_username: str
    from_first_name: str
    from_last_name: str
    reply_to_message_id: int  # 0 if not a reply
    is_edit: bool


_TEXT_KEYS = ("text", "caption")


def extract(payload: dict[str, Any], *, is_edit: bool) -> ExtractedMessage:
    """Pull our normalized fields out of a Telegram message dict.

    `payload` is a Telegram `Update.message` (or `edited_message`) serialized
    as a dict. We deliberately don't depend on python-telegram-bot's class
    layout here so a stored payload is forward-compatible.
    """
    chat = payload.get("chat", {}) or {}
    sender = payload.get("from", {}) or {}
    text = ""
    for k in _TEXT_KEYS:
        v = payload.get(k)
        if isinstance(v, str) and v:
            text = v
            break

    # Prefer edit_date for edits — that's the moment the user actually
    # produced this version.
    raw_date = payload.get("edit_date") if is_edit else payload.get("date")
    if not raw_date:
        raw_date = payload.get("date")
    sent_at = _parse_telegram_date(raw_date)

    reply_to = payload.get("reply_to_message") or {}
    reply_to_id = int(reply_to.get("message_id") or 0)

    # Build `meta` as everything from the payload except the fields we hoisted
    # into typed columns. Keeps the on-disk size down and avoids redundant
    # storage. We do keep `reply_to_message` as a snapshot for richer queries
    # later.
    hoisted = {"chat", "from", "text", "caption", "date", "edit_date", "reply_to_message", "message_id"}
    meta = {k: v for k, v in payload.items() if k not in hoisted}
    if reply_to:
        meta["reply_to_message"] = reply_to

    return ExtractedMessage(
        chat_id=int(chat.get("id") or 0),
        chat_type=str(chat.get("type") or ""),
        chat_title=str(chat.get("title") or chat.get("username") or chat.get("first_name") or ""),
        message_id=int(payload.get("message_id") or 0),
        sent_at=sent_at,
        content=text,
        meta=meta,
        from_user_id=int(sender.get("id") or 0),
        from_username=str(sender.get("username") or ""),
        from_first_name=str(sender.get("first_name") or ""),
        from_last_name=str(sender.get("last_name") or ""),
        reply_to_message_id=reply_to_id,
        is_edit=is_edit,
    )


def _parse_telegram_date(raw: Any) -> datetime:
    if isinstance(raw, (int, float)):
        return datetime.fromtimestamp(int(raw), tz=timezone.utc)
    if isinstance(raw, str):
        try:
            d = datetime.fromisoformat(raw)
            return d if d.tzinfo else d.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(tz=timezone.utc)


# --- write paths ------------------------------------------------------------

# Shared block: MERGE provider, source, identity (+ optional agent + edges).
# Then leaves `n` as the freshly-canonical note for downstream chain edges.
_PRELUDE = """
MERGE (p:provider {name: $provider_name})
ON CREATE SET p.created_at = datetime(), p.kind = 'telegram'

MERGE (s:source {provider_name: $provider_name, external_id: $chat_external_id})
ON CREATE SET s.created_at = datetime(),
              s.kind = 'telegram_chat',
              s.chat_type = $chat_type,
              s.title = $chat_title
SET s.title = CASE WHEN $chat_title <> '' THEN $chat_title ELSE s.title END,
    s.chat_type = $chat_type
MERGE (s)-[:provider]->(p)

MERGE (i:identity {provider_name: $provider_name, external_id: $author_external_id})
ON CREATE SET i.created_at = datetime(), i.kind = 'telegram_user'
SET i.username   = CASE WHEN $author_username   <> '' THEN $author_username   ELSE i.username   END,
    i.first_name = CASE WHEN $author_first_name <> '' THEN $author_first_name ELSE i.first_name END,
    i.last_name  = CASE WHEN $author_last_name  <> '' THEN $author_last_name  ELSE i.last_name  END
MERGE (i)-[:provider]->(p)

WITH p, s, i
FOREACH (_ IN CASE WHEN $auth_user_id IS NOT NULL THEN [1] ELSE [] END |
    MERGE (a:agent {auth_user_id: $auth_user_id})
      ON CREATE SET a.created_at = datetime()
    SET a.email = CASE WHEN $auth_email <> '' THEN $auth_email ELSE a.email END,
        a.name  = CASE WHEN $auth_name  <> '' THEN $auth_name  ELSE a.name  END
    MERGE (i)-[:agent]->(a)
    FOREACH (_ IN CASE WHEN $chat_type = 'private' THEN [1] ELSE [] END |
        MERGE (s)-[:owner]->(a)
        MERGE (s)-[:readable]->(a)
        MERGE (s)-[:writeable]->(a)
    )
)
"""


# Tail block: chain edges on the new note `n`. Same for both create paths.
_CHAIN_TAIL = """
WITH n, s
MATCH (n)-[:author]->(i:identity)

WITH n, s, i
OPTIONAL MATCH (prev_sent:input:note)-[:author]->(i)
WHERE (prev_sent)-[:source]->(s)
  AND prev_sent.note_id <> n.note_id
  AND prev_sent.sent_at < n.sent_at
WITH n, s, i, prev_sent ORDER BY prev_sent.sent_at DESC LIMIT 1
FOREACH (_ IN CASE WHEN prev_sent IS NOT NULL THEN [1] ELSE [] END |
    MERGE (n)-[:chained {kind: 'sent_at'}]->(prev_sent)
)

WITH n, s, i
OPTIONAL MATCH (prev_created:input:note)-[:author]->(i)
WHERE (prev_created)-[:source]->(s)
  AND prev_created.note_id <> n.note_id
  AND prev_created.created_at < n.created_at
WITH n, s, i, prev_created ORDER BY prev_created.created_at DESC LIMIT 1
FOREACH (_ IN CASE WHEN prev_created IS NOT NULL THEN [1] ELSE [] END |
    MERGE (n)-[:chained {kind: 'created_at'}]->(prev_created)
)

WITH n
OPTIONAL MATCH (target:input:note)
WHERE $reply_to_external_id <> 0
  AND target.provider_name = $provider_name
  AND target.external_chat_id = $chat_external_id
  AND target.external_id = $reply_to_external_id
  AND target.note_id <> n.note_id
WITH n, target LIMIT 1
FOREACH (_ IN CASE WHEN target IS NOT NULL THEN [1] ELSE [] END |
    MERGE (n)-[:chained {kind: 'reply'}]->(target)
)
RETURN n.note_id AS note_id
"""


# Path A: brand-new (non-edit) message. MERGE on (provider, chat, external_id)
# so a duplicate delivery is idempotent. The external_id is the Telegram
# message_id verbatim.
_CREATE_NEW_NOTE = _PRELUDE + """
WITH p, s, i
MERGE (n:input:note {
    provider_name: $provider_name,
    external_chat_id: $chat_external_id,
    external_id: $external_id
})
ON CREATE SET n.note_id = $note_id,
              n.content = $content,
              n.sent_at = datetime($sent_at_iso),
              n.created_at = datetime(),
              n.meta = $meta_json
MERGE (n)-[:author]->(i)
MERGE (n)-[:source]->(s)
""" + _CHAIN_TAIL


# Path B: edited_message. CREATE a fresh node (with a synthetic external_id
# that includes the edit timestamp so the (provider, chat, external_id)
# uniqueness constraint doesn't collide), then MERGE :overrides → the latest
# existing note for the same Telegram message id.
_CREATE_EDIT_NOTE = _PRELUDE + """
WITH p, s, i
CREATE (n:input:note {
    note_id: $note_id,
    provider_name: $provider_name,
    external_chat_id: $chat_external_id,
    external_id: $edit_external_id,
    original_external_id: $external_id,
    content: $content,
    sent_at: datetime($sent_at_iso),
    created_at: datetime(),
    meta: $meta_json,
    is_edit: true
})
MERGE (n)-[:author]->(i)
MERGE (n)-[:source]->(s)

WITH n, s, i
OPTIONAL MATCH (prev_version:input:note)
WHERE prev_version.provider_name = $provider_name
  AND prev_version.external_chat_id = $chat_external_id
  AND (prev_version.external_id = $external_id
       OR prev_version.original_external_id = $external_id)
  AND prev_version.note_id <> n.note_id
WITH n, s, i, prev_version ORDER BY prev_version.created_at DESC LIMIT 1
FOREACH (_ IN CASE WHEN prev_version IS NOT NULL THEN [1] ELSE [] END |
    MERGE (n)-[:overrides]->(prev_version)
)
""" + _CHAIN_TAIL


@dataclass
class WriteContext:
    """Caller-supplied identity binding info for the message's author."""
    auth_user_id: int | None
    auth_email: str
    auth_name: str


def write_message(extracted: ExtractedMessage, ctx: WriteContext) -> str:
    """Write one message to Neo4j. Returns the canonical note_id."""
    cfg = settings()
    new_note_id = str(uuid.uuid4())
    # For edits we synthesize a unique external_id so the per-message
    # uniqueness constraint doesn't collide with the original.
    edit_external_id = f"{extracted.message_id}:edit:{int(extracted.sent_at.timestamp())}"

    params = {
        "provider_name": cfg.provider_name,
        "chat_external_id": extracted.chat_id,
        "chat_type": extracted.chat_type,
        "chat_title": extracted.chat_title,
        "author_external_id": extracted.from_user_id,
        "author_username": extracted.from_username,
        "author_first_name": extracted.from_first_name,
        "author_last_name": extracted.from_last_name,
        "auth_user_id": ctx.auth_user_id,
        "auth_email": ctx.auth_email or "",
        "auth_name": ctx.auth_name or "",
        "note_id": new_note_id,
        "content": extracted.content,
        "sent_at_iso": extracted.sent_at.astimezone(timezone.utc).isoformat(),
        "meta_json": json.dumps(extracted.meta, separators=(",", ":"), ensure_ascii=False, default=str),
        "external_id": extracted.message_id,
        "edit_external_id": edit_external_id,
        "reply_to_external_id": extracted.reply_to_message_id,
    }

    cypher = _CREATE_EDIT_NOTE if extracted.is_edit else _CREATE_NEW_NOTE
    with driver().session() as s:
        result = s.execute_write(lambda tx: tx.run(cypher, **params).single())
    if result is None:
        return new_note_id
    return result.get("note_id") or new_note_id
