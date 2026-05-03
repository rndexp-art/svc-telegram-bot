"""FastAPI app for the telegram-bot service.

The HTTP surface is entirely internal:
  - GET  /healthz                                — for compose/dashboard probes
  - GET  /status                                  — queue stats (debug aid)
  - POST /internal/link-codes/{code}/redeem       — auth service redeems a
        one-time `/start` link code

In addition, the lifespan hook owns the Telegram polling bot and the queue
worker, so when the container starts/stops, both come along.
"""
from __future__ import annotations

import asyncio
import hmac
import logging
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Header, HTTPException, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from . import auth_client, bot, db, neo4j_writer, worker
from .config import settings


# uvicorn configures its own loggers but not the root, so app-level
# log.info(...) calls are silently dropped by default. Wire a sensible
# basicConfig so our startup / per-message diagnostics actually surface.
# `force=True` overrides any handler uvicorn installed on the root logger.
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    force=True,
)
# Telegram's HTTP retry chatter is noisy at INFO; tame it.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram.ext.Application").setLevel(logging.WARNING)
# Neo4j emits an INFO-level notification for every "CREATE … IF NOT EXISTS"
# that's already there. We run those on every startup; suppress the chatter.
logging.getLogger("neo4j.notifications").setLevel(logging.WARNING)

log = logging.getLogger(__name__)


# --- lifespan ---------------------------------------------------------------

_bot_app = None
_worker_task: asyncio.Task | None = None


@asynccontextmanager
async def _lifespan(app: FastAPI):
    # Local SQLite first so even if downstreams fail we can still inspect
    # what we received.
    db.init()

    # Neo4j: verify connectivity + ensure constraints exist. If neo4j isn't
    # ready yet (compose order), wait briefly and retry — `depends_on`
    # already gates this, but a healthy container can still boot before
    # neo4j accepts auth.
    last_err: Exception | None = None
    for attempt in range(30):
        try:
            neo4j_writer.init()
            neo4j_writer.ensure_schema()
            last_err = None
            break
        except Exception as e:
            last_err = e
            log.warning("neo4j not ready (attempt %d): %s", attempt + 1, e)
            await asyncio.sleep(2)
    if last_err is not None:
        # We still start — the worker will keep retrying — but make it loud.
        log.error("neo4j init failed after retries; worker will keep trying: %s", last_err)

    # Telegram bot polling.
    global _bot_app, _worker_task
    _bot_app = bot.build()
    await bot.start(_bot_app)

    # Background queue drainer.
    _worker_task = asyncio.create_task(worker.run(), name="queue-worker")

    try:
        yield
    finally:
        if _worker_task is not None:
            _worker_task.cancel()
            try:
                await _worker_task
            except (asyncio.CancelledError, Exception):
                pass
        if _bot_app is not None:
            await bot.stop(_bot_app)
        auth_client.close()
        neo4j_writer.close()


app = FastAPI(title="rndexp-art telegram-bot", docs_url=None, redoc_url=None, lifespan=_lifespan)


# --- internal-token guard ---------------------------------------------------

def _require_internal_token(x_internal_token: str | None) -> None:
    expected = settings().auth_internal_token
    # `hmac.compare_digest` to avoid timing-side-channel exposure of the
    # token's prefix length.
    if not x_internal_token or not hmac.compare_digest(x_internal_token, expected):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="bad internal token")


# --- public-ish (but only on the docker network) endpoints -----------------

@app.get("/healthz")
def healthz() -> dict:
    # Don't fail healthz on transient downstream issues — the container is
    # alive iff its event loop runs and SQLite is reachable.
    try:
        db.queue_stats()
    except Exception as e:
        return JSONResponse({"ok": False, "error": str(e)[:200]}, status_code=503)
    return {"ok": True}


@app.get("/status")
def status_endpoint(x_internal_token: str | None = Header(default=None)) -> dict:
    _require_internal_token(x_internal_token)
    return {
        "queue": db.queue_stats(),
        "settings": {
            "provider_name": settings().provider_name,
            "link_base_url": settings().link_base_url,
            "neo4j_uri": settings().neo4j_uri,
        },
    }


# --- /internal API (auth → bot) --------------------------------------------

class _RedeemPayload(BaseModel):
    auth_user_id: int


@app.post("/internal/link-codes/{code}/redeem")
async def redeem_link_code(
    code: str,
    payload: _RedeemPayload,
    x_internal_token: str | None = Header(default=None),
) -> dict[str, Any]:
    """Called by the auth service when an authenticated user opens
    `https://auth.rndexp.art/link/telegram?code=...`.

    Body: `{"auth_user_id": <int>}`
    Returns: `{telegram_id, username, first_name, last_name}` or 410.

    On success, drops the cached binding for this telegram_id so the next
    inbound message picks up the link without waiting for the cache TTL.
    """
    _require_internal_token(x_internal_token)
    if payload.auth_user_id <= 0:
        raise HTTPException(400, "auth_user_id must be positive")

    code_row = await asyncio.to_thread(
        db.redeem_link_code, code, auth_user_id=payload.auth_user_id,
    )
    if code_row is None:
        raise HTTPException(410, "link code missing, expired, or already redeemed by someone else")

    auth_client.invalidate(code_row.telegram_id)
    return {
        "telegram_id": code_row.telegram_id,
        "username": code_row.username,
        "first_name": code_row.first_name,
        "last_name": code_row.last_name,
    }
