# AGENTS.md — telegram-bot service

This is a service of the [rndexpart gateway](../../AGENTS.md). Read the gateway's AGENTS.md first.

## What this service is

A Telegram bot that ingests every incoming message into Neo4j as `:input:note`
nodes, plus a small HTTP surface that the auth service uses to redeem one-time
codes for binding a Telegram identity to a rndexp.art account.

- Public hostname: none. The bot uses Telegram long-polling and does not need
  a webhook, so it has no `caddy.fragment` site block.
- Internal port: **8004** (FastAPI; only reachable on the docker network — used
  for `/healthz` and the auth↔bot internal API).
- Bot tokens (one per env) come from the `TELEGRAM_BOT_TOKEN` env var. Local
  dev and production use different bots so they don't fight over polling.

## Two halves of the service

1. **Receiver** (`bot.py` + `handlers.py`)
   - python-telegram-bot `Application` running long-polling.
   - Every message / edited_message / `/start` is persisted into the local
     SQLite queue (`messages_queue`). No Neo4j calls happen on the receive
     path — that keeps Telegram's update loop fast and survives Neo4j outages.
   - `/start` additionally generates a one-time link code and DMs the user a
     URL to `https://auth.rndexp.art/link/telegram?code=...`. The auth service
     validates the code via the bot's internal API.

2. **Worker** (`worker.py` + `neo4j_writer.py`)
   - Background asyncio task that drains `messages_queue`, batches a few
     messages per transaction, and writes them to Neo4j per the graph schema
     below. Messages are kept in the queue until the write succeeds; on error
     the row is left pending with `attempts` incremented for visibility.

## Neo4j graph schema

Per-message ingestion creates / merges:

| Element | Identity | Notes |
|---|---|---|
| `(:provider {name})` | unique `name` | Created once on first message. Identifies "telegram-bot". |
| `(:source {provider_name, external_id})` | composite | One per Telegram chat. `chat_type` ∈ {private,group,supergroup,channel}. |
| `(:identity {provider_name, external_id})` | composite | One per Telegram user. `external_id` = telegram user id. |
| `(:agent {auth_user_id})` | unique `auth_user_id` | One per rndexp.art user. Created lazily when an identity binds. |
| `(:input:note {note_id})` | UUID `note_id` | Multi-label. Holds `content`, `sent_at`, `created_at`, `meta` (JSON), `external_id`, `external_chat_id`. |

Relationships:

| Edge | Direction | Created when |
|---|---|---|
| `(:source)-[:provider]->(:provider)` | once per source | First message in chat. |
| `(:identity)-[:provider]->(:provider)` | once per identity | First message from sender. Identity = an account in some provider's system. |
| `(:input:note)-[:author]->(:identity)` | every note | Always. |
| `(:input:note)-[:source]->(:source)` | every note | Always. |
| `(:identity)-[:agent]->(:agent)` | once per identity | Only when telegram identity is bound to an auth user. Re-merged on every message so late binding catches up automatically. |
| `(:source)-[:owner\|readable\|writeable]->(:agent)` | per private chat, per bound user | Set on first bound message in a private DM. Re-merged every message. Group chats get no auto-owner. |
| `(:input:note)-[:chained {kind:'sent_at'}]->(:input:note)` | per note (if prior exists) | Latest prior note from same author in same source by `sent_at`. |
| `(:input:note)-[:chained {kind:'created_at'}]->(:input:note)` | per note (if prior exists) | Latest prior note from same author in same source by `created_at`. |
| `(:input:note)-[:chained {kind:'reply'}]->(:input:note)` | when message is a Telegram reply | Edge to the replied-to note (looked up by `external_chat_id` + Telegram message id). |
| `(:input:note)-[:overrides]->(:input:note)` | edited_message | New version → previous version. |

The user spec describes `:chained` as bidirectional. Cypher edges are
directed; we store one edge per pair and query without direction
(`MATCH (a)-[:chained]-(b)`).

## Bot ↔ auth binding flow

```
user → /start             user opens link               auth → bot
  ┌──────────┐ DM         ┌──────────────────────┐      ┌──────────┐
  │ telegram │──────────▶ │ auth.rndexp.art/link │ ───▶ │ /internal│
  │   bot    │ link URL   │ /telegram?code=ABC   │POST  │ /link-   │
  └──────────┘            └──────────────────────┘      │ codes/ABC│
                                                        │ /redeem  │
                                                        └──────────┘
                                                            │
                                                            ▼
                                                    auth: User.telegram_id = X
                                                    auth → 200 "linked"
```

1. User sends `/start` to the bot.
2. Bot generates a one-time code (`token_urlsafe(24)`), stores
   `(code, telegram_user_id, expires_at)` in the local SQLite `link_codes`
   table, replies with `https://auth.rndexp.art/link/telegram?code=...`.
3. User opens the URL. If not signed in, auth's normal login flow kicks in
   first, then redirects back here.
4. Auth posts the code to the bot's internal endpoint with the shared
   `AUTH_INTERNAL_TOKEN` header. Bot returns the telegram user id + name and
   marks the code consumed.
5. Auth sets `User.telegram_id = telegram_user_id` (refusing if another user
   already has it) and renders a "linked" page.

## Required env vars

| Var | Purpose |
|---|---|
| `TELEGRAM_BOT_TOKEN` | Bot API token. **Different for local vs production** — each env runs its own bot so they don't fight over the long-poll cursor. |
| `AUTH_INTERNAL_BASE_URL` | Where the bot reaches the auth service. Defaults to `http://auth:8001`. |
| `AUTH_INTERNAL_TOKEN` | Shared secret on the bot↔auth internal API. Auth presents this to redeem link codes; bot presents this to look up `auth_user_id` for a `telegram_id`. |
| `NEO4J_URI` | Defaults to `bolt://neo4j:7687`. |
| `NEO4J_USER` / `NEO4J_PASSWORD` | Same credentials the rest of the stack uses. |
| `TELEGRAM_DB_PATH` | SQLite queue location. Defaults to `/data/telegram.db`. |
| `TELEGRAM_PROVIDER_NAME` | Value of `provider.name` in the graph. Defaults to `telegram-bot`. |
| `TELEGRAM_LINK_BASE_URL` | URL prefix the bot uses when DMing users the link. Defaults to `https://auth.rndexp.art`. Override to `https://auth.rndexp.localhost` for local dev. |
| `TELEGRAM_WORKER_INTERVAL` | Worker poll interval seconds. Defaults to `1`. |

## Conventions / gotchas

- The bot deliberately does **not** create a Caddy site block. The compose
  fragment exposes `:8004` only on the docker network so the auth container
  can reach `/internal/...`. Health checks happen via the docker socket from
  the dashboard, same as every other service.
- Two bot processes polling the same token will steal each other's updates.
  Keep `TELEGRAM_BOT_TOKEN` per-env and don't `compose up` twice.
- Long messages, photos, files: only the text part of a message is stored in
  `content`. The full Telegram payload (including caption, photo file_ids,
  document refs, voice notes, etc.) is preserved on the note in `meta` as
  JSON, so we never lose anything but we also don't blow up `content` with
  binary blobs.
- SQLite WAL mode is on so the worker reads while the receiver writes.

## Migration to a submodule

Currently in-tree under `services/telegram-bot/`. Convert with the same recipe
as `services/auth/AGENTS.md` documents once `rndexp-art/svc-telegram-bot`
exists.
