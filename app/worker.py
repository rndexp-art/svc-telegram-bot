"""Background worker that drains the SQLite queue into Neo4j.

Runs as an asyncio task on the same event loop as the bot's polling loop.
The actual Neo4j writes are synchronous (the official driver doesn't ship
an asyncio API everywhere), so we offload them to a threadpool via
`asyncio.to_thread` to keep the polling loop responsive.

Failures: each row carries an `attempts` counter. We retry up to
`worker_max_attempts`, then leave the row in the queue with `last_error`
populated so an operator can inspect it without losing data.
"""
from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

from . import auth_client, db, neo4j_writer
from .config import settings


log = logging.getLogger(__name__)


def _process_one(row: db.QueuedMessage) -> None:
    """Synchronous: extract → look up author binding → write to Neo4j → mark
    processed. Called from a worker thread via `asyncio.to_thread`."""
    try:
        extracted = neo4j_writer.extract(row.payload, is_edit=(row.kind == "edited_message"))
    except Exception as e:
        # Bad payload — count an attempt but don't crash the worker.
        db.mark_failed(row.id, f"extract: {e}")
        return

    binding = auth_client.lookup_binding(extracted.from_user_id) if extracted.from_user_id else None
    ctx = neo4j_writer.WriteContext(
        auth_user_id=binding.auth_user_id if binding else None,
        auth_email=binding.email if binding else "",
        auth_name=binding.name if binding else "",
    )

    try:
        neo4j_writer.write_message(extracted, ctx)
    except Exception as e:
        log.exception("neo4j write failed for queue row %s", row.id)
        db.mark_failed(row.id, f"write: {e}")
        return
    db.mark_processed(row.id)


async def _drain_once() -> int:
    cfg = settings()
    rows = await asyncio.to_thread(db.claim_pending, cfg.worker_batch_size)
    if not rows:
        return 0
    for row in rows:
        await asyncio.to_thread(_process_one, row)
    return len(rows)


async def run() -> None:
    """The worker loop. Returns only on cancellation."""
    cfg = settings()
    log.info("queue worker started (interval=%.2fs, batch=%d)",
             cfg.worker_interval, cfg.worker_batch_size)
    next_gc = 0.0
    loop = asyncio.get_running_loop()
    try:
        while True:
            try:
                processed = await _drain_once()
            except Exception:
                # Should be impossible — _process_one swallows everything.
                # But if something does escape, log and back off rather than
                # killing the worker task.
                log.exception("unexpected error in worker loop")
                processed = 0

            now = loop.time()
            if now >= next_gc:
                # Periodic GC: drop processed rows older than a week,
                # expired link codes, etc.
                try:
                    await asyncio.to_thread(db.gc_processed, timedelta(days=7))
                    await asyncio.to_thread(db.gc_link_codes)
                except Exception:
                    log.exception("queue GC failed")
                next_gc = now + 60 * 60  # hourly

            # Tight loop while there's work; back off when idle.
            if processed == 0:
                await asyncio.sleep(cfg.worker_interval)
    except asyncio.CancelledError:
        log.info("queue worker cancelled")
        raise
