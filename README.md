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