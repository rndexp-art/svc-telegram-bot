"""Runtime configuration. All knobs come from env vars (see ../.env.example)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None, *, required: bool = False) -> str:
    val = os.environ.get(name, default)
    if required and not val:
        raise RuntimeError(f"Missing required env var: {name}")
    return val or ""


@dataclass(frozen=True)
class Settings:
    bot_token: str = field(default_factory=lambda: _env("TELEGRAM_BOT_TOKEN"))
    db_path: str = field(default_factory=lambda: _env("TELEGRAM_DB_PATH", "/data/telegram.db"))
    provider_name: str = field(default_factory=lambda: _env("TELEGRAM_PROVIDER_NAME", "telegram-bot"))
    link_base_url: str = field(default_factory=lambda: _env("TELEGRAM_LINK_BASE_URL", "https://auth.rndexp.art").rstrip("/"))
    worker_interval: float = field(default_factory=lambda: float(_env("TELEGRAM_WORKER_INTERVAL", "1") or "1"))

    neo4j_uri: str = field(default_factory=lambda: _env("NEO4J_URI", "bolt://neo4j:7687"))
    neo4j_user: str = field(default_factory=lambda: _env("NEO4J_USER", "neo4j"))
    neo4j_password: str = field(default_factory=lambda: _env("NEO4J_PASSWORD"))

    auth_internal_base_url: str = field(default_factory=lambda: _env("AUTH_INTERNAL_BASE_URL", "http://auth:8001").rstrip("/"))
    auth_internal_token: str = field(default_factory=lambda: _env("AUTH_INTERNAL_TOKEN"))

    # How long a /start link code is valid (seconds).
    link_code_ttl_seconds: int = 60 * 30
    # How many queued messages to process per worker tick.
    worker_batch_size: int = 25
    # Per-row attempt cap before we stop retrying — the row stays visible in
    # the DB so an operator can inspect `last_error`.
    worker_max_attempts: int = 10


_settings: Settings | None = None


def settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
        if not _settings.bot_token:
            raise RuntimeError(
                "TELEGRAM_BOT_TOKEN is required. Get one from @BotFather on Telegram."
            )
        if not _settings.neo4j_password:
            raise RuntimeError("NEO4J_PASSWORD is required.")
        if not _settings.auth_internal_token:
            raise RuntimeError(
                "AUTH_INTERNAL_TOKEN is required. Generate with: "
                "python -c 'import secrets; print(secrets.token_urlsafe(48))'"
            )
    return _settings
