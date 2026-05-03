"""python-telegram-bot Application bootstrap.

The bot runs in long-polling mode. We start the Application's components
manually (rather than `run_polling()`) so we can co-host with FastAPI in
the same event loop and shut down cleanly on lifespan exit.
"""
from __future__ import annotations

import logging

from telegram import Update
from telegram.ext import (
    Application,
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    filters,
)

from . import handlers
from .config import settings


log = logging.getLogger(__name__)


def build() -> Application:
    cfg = settings()
    app = ApplicationBuilder().token(cfg.bot_token).build()

    app.add_handler(CommandHandler("start", handlers.on_start))
    # All other text/photo/document/voice/etc. messages — the handler doesn't
    # care; it just persists the raw payload onto the queue.
    app.add_handler(MessageHandler(~filters.COMMAND, handlers.on_message))
    app.add_handler(MessageHandler(filters.UpdateType.EDITED_MESSAGE, handlers.on_edited_message))
    app.add_handler(MessageHandler(filters.UpdateType.EDITED_CHANNEL_POST, handlers.on_edited_message))

    return app


async def start(app: Application) -> None:
    """Start the Application's polling components in-place. Caller is
    responsible for awaiting `stop()` on shutdown."""
    await app.initialize()
    await app.start()
    # `allowed_updates` is the standard knob for limiting which update types
    # the long-poll cursor returns — we ask for messages, edited messages,
    # channel posts, and edited channel posts.
    await app.updater.start_polling(
        allowed_updates=[
            Update.MESSAGE,
            Update.EDITED_MESSAGE,
            Update.CHANNEL_POST,
            Update.EDITED_CHANNEL_POST,
        ],
        drop_pending_updates=False,
    )
    log.info("telegram bot polling started")


async def stop(app: Application) -> None:
    try:
        if app.updater is not None and app.updater.running:
            await app.updater.stop()
        if app.running:
            await app.stop()
        await app.shutdown()
    except Exception:
        log.exception("error while stopping telegram bot")
