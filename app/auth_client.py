"""Tiny client for the auth service's `/internal/telegram` API.

Used by the worker to look up the rndexp.art `auth_user_id` for a given
Telegram user id, so the writer can stamp `:agent` / ownership edges.

Requests carry the shared `AUTH_INTERNAL_TOKEN` in the
`X-Internal-Token` header. The auth service rejects anything without it.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import httpx

from .config import settings


log = logging.getLogger(__name__)


_DEFAULT_TIMEOUT = httpx.Timeout(connect=2.0, read=5.0, write=5.0, pool=2.0)
_client: httpx.Client | None = None


def _get_client() -> httpx.Client:
    global _client
    if _client is None:
        cfg = settings()
        _client = httpx.Client(
            base_url=cfg.auth_internal_base_url,
            timeout=_DEFAULT_TIMEOUT,
            headers={"X-Internal-Token": cfg.auth_internal_token},
        )
    return _client


def close() -> None:
    global _client
    if _client is not None:
        _client.close()
        _client = None


@dataclass
class AuthBinding:
    auth_user_id: int
    email: str
    name: str


# Tiny in-process LRU. The auth → telegram_id → auth_user_id mapping changes
# only when a user (un)links, so a 60s TTL is plenty for the worker hot path.
# We don't bother with eviction by size — Telegram user ids are small ints
# and `dict` is fine at the scale of one bot.
_cache: dict[int, tuple[float, AuthBinding | None]] = {}
_CACHE_TTL_SECONDS = 60.0


def _cached(telegram_id: int) -> AuthBinding | None | str:
    """Returns the cached binding, None for "definitely no binding", or the
    sentinel string 'miss' if the cache has nothing fresh.
    """
    import time
    entry = _cache.get(telegram_id)
    if entry is None:
        return "miss"
    expires_at, binding = entry
    if expires_at < time.monotonic():
        return "miss"
    return binding


def _store(telegram_id: int, binding: AuthBinding | None) -> None:
    import time
    _cache[telegram_id] = (time.monotonic() + _CACHE_TTL_SECONDS, binding)


def invalidate(telegram_id: int | None = None) -> None:
    """Drop a cached entry — call this from the link-redeem path so the very
    next message from the just-bound user picks up the binding without
    waiting for the TTL."""
    if telegram_id is None:
        _cache.clear()
    else:
        _cache.pop(telegram_id, None)


def lookup_binding(telegram_id: int) -> AuthBinding | None:
    """Resolve telegram_id → AuthBinding. Returns None if unbound or if the
    auth service is unreachable. Auth-service outages are non-fatal: we just
    write the message without an :agent edge.
    """
    if telegram_id <= 0:
        return None
    cached = _cached(telegram_id)
    if cached != "miss":
        return cached  # type: ignore[return-value]
    try:
        r = _get_client().get(f"/internal/telegram/users/{telegram_id}")
    except httpx.HTTPError as e:
        log.warning("auth lookup failed for telegram_id=%s: %s", telegram_id, e)
        return None  # don't cache transient failures
    if r.status_code == 404:
        _store(telegram_id, None)
        return None
    if r.status_code != 200:
        log.warning("auth lookup unexpected status %s for telegram_id=%s: %s",
                    r.status_code, telegram_id, r.text[:200])
        return None
    try:
        data: dict[str, Any] = r.json()
    except ValueError:
        log.warning("auth lookup returned non-JSON for telegram_id=%s", telegram_id)
        return None
    binding = AuthBinding(
        auth_user_id=int(data.get("user_id") or 0),
        email=str(data.get("email") or ""),
        name=str(data.get("name") or ""),
    )
    if binding.auth_user_id <= 0:
        _store(telegram_id, None)
        return None
    _store(telegram_id, binding)
    return binding
