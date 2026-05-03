# telegram-bot service

A submodule of [rndexp-art/rndexpart](https://github.com/rndexp-art/rndexpart).
Runs the Telegram bot that ingests user notes into Neo4j and bridges Telegram
identities to the auth service.

See [AGENTS.md](AGENTS.md) for the design.

## Files

- `compose.fragment.yml` — included by the gateway compose when `telegram-bot`
  is enabled in `config/services.yml`.
- `caddy.fragment` — intentionally minimal; the bot has no public HTTP surface.
- `Dockerfile` — Python 3.12 slim image, runs FastAPI + the bot's polling loop.
- `app/` — Python source.
- `.env.example` — required env vars (real values live in the gateway's
  `.env` / GH Actions Secrets).

## Local dev

```sh
# from the gateway repo root
tools/rndexp service enable telegram-bot --env local
tools/rndexp up
tools/rndexp logs telegram-bot
```

The local bot uses a separate token from the production bot, so you can run
both at once without them stealing each other's updates.

## Internal port

Listens on **8004** on the docker network only. No public ingress.
