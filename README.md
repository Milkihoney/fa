# GAMEHUB — Telegram games platform

Single-file MVP: Telegram bot + FastAPI + embedded Mini App + SQLite.

## Included
- Mini App: global matchmaking for word duels and Mafia rooms.
- Word game: alternating word chain, dictionary check, score and match history.
- Mafia: 5–8 player rooms, mafia/doctor/detective/citizen roles, night actions, day voting.
- Telegram group commands: `/words`, `/mafia`, `/joinmafia`, `/players`, `/startmafia`, `/stopgame`, `/games`.
- SQLite profiles, ratings, XP and match state.

## Files
- `main.py` — the whole application.
- `requirements.txt` — Python dependencies.

## Run locally
1. Install Python 3.11+.
2. `pip install -r requirements.txt`
3. Set environment variables:
   - `BOT_TOKEN` — token from @BotFather
   - `TELEGRAM_BOT_USERNAME` — bot username without @ (optional)
   - `PUBLIC_URL` — public HTTPS URL of this app (required for Mini App in Telegram)
   - `DATABASE_PATH` — SQLite file path (default `gamehub.sqlite3`)
4. Run: `python main.py`
5. Open `http://localhost:8000/health` to check server.

For browser-only local UI testing (no Telegram authentication): `DEV_MODE=true` and run `uvicorn main:app --port 8000`. Demo mode is for local testing only; disable it in production.

## Production configuration and diagnostics

For Bothost or another host, configure these environment variables:

- `BOT_TOKEN` — the exact BotFather token for the bot that opens this Mini App. Do not add quotes or paste a token from another bot.
- `PUBLIC_URL` — the deployed public HTTPS address of this application.
- `TELEGRAM_BOT_USERNAME` — optional username without `@`; if configured, keep it consistent with the token's bot.
- `DATABASE_PATH` — a path on persistent storage so profiles and matches survive rebuilds.
- `DEV_MODE=false` (or leave it unset) in production.

At startup, the application calls Telegram `getMe` and logs the public bot username and ID. Check that the logged username is the same bot whose Mini App users opened. The token itself is never logged. The `/health` endpoint also checks that SQLite can be opened and queried; a healthy response includes `"database": "ok"`.

Telegram authorization follows Telegram's current bot-token HMAC rules: every initData field is included in the check string except `hash` (including the optional `signature` field). The optional `signature` is excluded only when a third party performs the separate Ed25519 validation.

Telegram authorization failures now include a safe diagnostic code:
- `bad_hash` — the initData signature does not match the configured bot token. First check that `BOT_TOKEN` belongs to the bot shown in the startup log and that the Mini App is opened from that bot.
- `expired_or_future_auth_date` — the launch data is stale or the server clock is wrong; fully close and reopen the Mini App.
- `duplicate_fields`, `missing_or_invalid_hash`, or `invalid_user_payload` — the launch data arrived malformed.

Never paste `BOT_TOKEN`, the full `initData`, or request headers into chat or public logs. The diagnostic code and the startup line containing only the bot username/ID are sufficient.

## Telegram setup
1. Create a bot with @BotFather and copy the token.
2. Send `/setmenubutton` to @BotFather, select your bot, set button text (e.g. `Играть`) and URL to your deployed HTTPS URL.
3. In BotFather, use `/setprivacy` and disable privacy if you want the bot to read ordinary group messages for `/words` local gameplay. Add the bot as a group admin if needed for group moderation/management.
4. Users should open the bot privately with `/start` before local Mafia, so the bot can send secret roles by DM.

## Deploy on Render (simple path)
1. Create a GitHub repository and upload `main.py`, `requirements.txt`, and this README.
2. In Render, create a **Web Service** from that repository.
3. Runtime: Python. Build command: `pip install -r requirements.txt`. Start command: `python main.py`.
4. Add environment variables `BOT_TOKEN` and `PUBLIC_URL` (your Render HTTPS URL). Add `DATABASE_PATH=/var/data/gamehub.sqlite3`.
5. Set `DATABASE_PATH=/var/data/gamehub.sqlite3`. Attach a persistent disk mounted at `/var/data` so SQLite survives deploys/restarts. Render persistent disks are available on paid services; without one, SQLite data is ephemeral.
6. Deploy, then set the bot's Mini App URL in BotFather to the Render HTTPS URL. The free web-service tier can spin down after inactivity, so it is suitable for a first test but not reliable for an always-online Telegram bot.

## Important MVP notes
- Keep exactly one running instance while using Telegram long polling and SQLite.
- `DEV_MODE` must be false/unset in production.
- SQLite is suitable for an early MVP with one service instance. For multiple instances, move state to PostgreSQL and Redis.
- Word validation uses `wordfreq` for Russian. If it is unavailable, a small built-in fallback vocabulary is used.
- Local group word mode needs bot privacy mode disabled to receive ordinary chat messages.
- Local Mafia is a basic command-driven prototype. Global Mafia is played inside the Mini App.