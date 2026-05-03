"""python-telegram-bot handlers.

The receive path does the bare minimum — serialize the update onto the
SQLite queue and reply to `/start` with a binding link. All heavy lifting
(Neo4j writes, auth lookups) happens in the worker.
"""
from __future__ import annotations

import logging
from typing import Any

from telegram import Update
from telegram.ext import ContextTypes

from . import db
from .config import settings


log = logging.getLogger(__name__)


def _payload(message_obj: Any) -> dict[str, Any]:
    """python-telegram-bot's `Message` exposes `.to_dict()` which returns a
    JSON-friendly snapshot. We persist that verbatim — replays only need
    the snapshot, not the live model."""
    return message_obj.to_dict() if message_obj is not None else {}


async def on_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """`/start` command handler.

    1. Enqueue the message like any other so it lands in the graph.
    2. Mint a one-time link code and reply with the URL the user should open
       in a browser to bind their Telegram account to a rndexp.art account.
    """
    msg = update.effective_message
    user = update.effective_user
    if msg is not None:
        try:
            db.enqueue_message("message", _payload(msg))
        except Exception:
            log.exception("failed to enqueue /start message")

    if user is None or msg is None:
        return

    cfg = settings()
    code = db.mint_link_code(
        telegram_id=user.id,
        username=user.username or "",
        first_name=user.first_name or "",
        last_name=user.last_name or "",
    )
    url = f"{cfg.link_base_url}/link/telegram?code={code.code}"
    ttl_min = cfg.link_code_ttl_seconds // 60
    text = (
        f"Hi {user.first_name or 'there'}! 👋\n\n"
        f"Every message you send here becomes a note in your rndexp.art graph.\n\n"
        f"To link this Telegram account to your rndexp.art account, open the "
        f"link below in a browser within {ttl_min} minutes:\n\n{url}\n\n"
        f"After linking, the bot will know which rndexp.art user you are and "
        f"can scope ownership of this chat accordingly."
    )
    await msg.reply_text(text, disable_web_page_preview=True)


async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Catch-all for non-edit messages."""
    msg = update.effective_message
    if msg is None:
        return
    try:
        db.enqueue_message("message", _payload(msg))
    except Exception:
        log.exception("failed to enqueue inbound message")


async def on_edited_message(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Catch-all for edited messages — kept distinct from regular messages
    so the worker can route to the override-aware Cypher path."""
    msg = update.edited_message or update.edited_channel_post
    if msg is None:
        return
    try:
        db.enqueue_message("edited_message", _payload(msg))
    except Exception:
        log.exception("failed to enqueue edited message")
