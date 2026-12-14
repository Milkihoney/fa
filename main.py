"""GAMEHUB — single-file Telegram game platform.

Run: python main.py
Required env: BOT_TOKEN, PUBLIC_URL, TELEGRAM_BOT_USERNAME
Optional: DATABASE_PATH, DEV_MODE
"""
from __future__ import annotations

import asyncio
import hashlib
import hmac
import html
import json
import logging
import os
import random
import re
import secrets
import sqlite3
import time
import uuid
from contextlib import closing
from typing import Any
from urllib.parse import parse_qsl

from aiogram import Bot, Dispatcher, F
from aiogram.filters import Command, CommandStart
from aiogram.types import Message, WebAppInfo, InlineKeyboardMarkup, InlineKeyboardButton
from fastapi import FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel
import uvicorn

try:
    from wordfreq import zipf_frequency
except Exception:
    zipf_frequency = None

try:
    import pymorphy3
    MORPH = pymorphy3.MorphAnalyzer()
except Exception:
    MORPH = None

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("gamehub")

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
PUBLIC_URL = os.getenv("PUBLIC_URL", "http://localhost:8000").strip().rstrip("/")
if PUBLIC_URL and not PUBLIC_URL.startswith(("http://", "https://")):
    PUBLIC_URL = "https://" + PUBLIC_URL
BOT_USERNAME = os.getenv("TELEGRAM_BOT_USERNAME", "")
DATABASE_PATH = os.getenv("DATABASE_PATH", "gamehub.sqlite3")
DEV_MODE = os.getenv("DEV_MODE", "false").lower() == "true"
MIN_MAFIA_PLAYERS = 5
MAX_MAFIA_PLAYERS = 8
TURN_SECONDS = 45

app = FastAPI(title="GAMEHUB", version="1.0.0")
bot: Bot | None = None
dp = Dispatcher()

# Active realtime connections are scoped to one application process.
match_sockets: dict[str, dict[int, set[WebSocket]]] = {}
match_sockets_lock = asyncio.Lock()


async def broadcast_match(match_id: str) -> None:
    with closing(db()) as con:
        row = con.execute("SELECT * FROM matches WHERE id=?", (match_id,)).fetchone()
        if not row:
            return
        state = json.loads(row["state"])
        status = row["status"]
        updated_at = row["updated_at"]
    async with match_sockets_lock:
        recipients = [(uid, ws) for uid, sockets in match_sockets.get(match_id, {}).items() for ws in list(sockets)]
    stale = []
    for uid, ws in recipients:
        try:
            await ws.send_json({"type": "state", "id": match_id, "game": row["game"],
                                "status": status, "updated_at": updated_at,
                                "state": public_match_state(state, uid, row["game"])})
        except Exception:
            stale.append((uid, ws))
    if stale:
        async with match_sockets_lock:
            for uid, ws in stale:
                match_sockets.get(match_id, {}).get(uid, set()).discard(ws)


@app.websocket("/ws/match/{match_id}")
async def match_websocket(websocket: WebSocket, match_id: str):
    await websocket.accept()
    uid = None
    try:
        # Browser WebSocket cannot set custom headers; authenticate as the first frame.
        auth = await asyncio.wait_for(websocket.receive_json(), timeout=10)
        user = await current_user(str(auth.get("init_data") or ""))
        uid = user["id"]
        with closing(db()) as con:
            row = con.execute(
                "SELECT m.* FROM matches m JOIN match_players p ON p.match_id=m.id WHERE m.id=? AND p.user_id=?",
                (match_id, uid)
            ).fetchone()
        if not row:
            await websocket.close(code=1008, reason="match access denied")
            return
        async with match_sockets_lock:
            match_sockets.setdefault(match_id, {}).setdefault(uid, set()).add(websocket)
        state = json.loads(row["state"])
        await websocket.send_json({"type": "state", "id": match_id, "game": row["game"],
                                   "status": row["status"], "updated_at": row["updated_at"],
                                   "state": public_match_state(state, uid, row["game"])})
        while True:
            message = await websocket.receive_json()
            if message.get("type") == "ping":
                await websocket.send_json({"type": "pong"})
    except (WebSocketDisconnect, asyncio.TimeoutError):
        pass
    except Exception as exc:
        log.info("WebSocket closed for match %s: %s", match_id, type(exc).__name__)
        try:
            await websocket.close(code=1008)
        except Exception:
            pass
    finally:
        if uid is not None:
            async with match_sockets_lock:
                match_sockets.get(match_id, {}).get(uid, set()).discard(websocket)
                if not match_sockets.get(match_id, {}).get(uid):
                    match_sockets.get(match_id, {}).pop(uid, None)
                if not match_sockets.get(match_id):
                    match_sockets.pop(match_id, None)

# ----------------------------- Database ------------------------------------
def db() -> sqlite3.Connection:
    con = sqlite3.connect(DATABASE_PATH, timeout=15)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA foreign_keys=ON")
    return con


def init_db() -> None:
    with closing(db()) as con:
        con.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY, name TEXT NOT NULL, username TEXT DEFAULT '',
            xp INTEGER NOT NULL DEFAULT 0, words_rating INTEGER NOT NULL DEFAULT 1000,
            capitals_rating INTEGER NOT NULL DEFAULT 1000, mafia_rating INTEGER NOT NULL DEFAULT 1000, wins INTEGER NOT NULL DEFAULT 0,
            losses INTEGER NOT NULL DEFAULT 0, created_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS queues (
            game TEXT NOT NULL, user_id INTEGER NOT NULL UNIQUE, joined_at REAL NOT NULL,
            PRIMARY KEY(game,user_id), FOREIGN KEY(user_id) REFERENCES users(id)
        );
        CREATE TABLE IF NOT EXISTS matches (
            id TEXT PRIMARY KEY, game TEXT NOT NULL, status TEXT NOT NULL,
            state TEXT NOT NULL, created_at REAL NOT NULL, updated_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS match_players (
            match_id TEXT NOT NULL, user_id INTEGER NOT NULL, seat INTEGER NOT NULL,
            PRIMARY KEY(match_id,user_id), FOREIGN KEY(match_id) REFERENCES matches(id),
            FOREIGN KEY(user_id) REFERENCES users(id)
        );
        CREATE TABLE IF NOT EXISTS chat_games (
            chat_id INTEGER PRIMARY KEY, game TEXT NOT NULL, state TEXT NOT NULL,
            updated_at REAL NOT NULL
        );
        CREATE TABLE IF NOT EXISTS global_games (
            game TEXT PRIMARY KEY, match_id TEXT NOT NULL,
            FOREIGN KEY(match_id) REFERENCES matches(id)
        );
        CREATE TABLE IF NOT EXISTS game_rooms (
            code TEXT PRIMARY KEY, game TEXT NOT NULL, host_id INTEGER NOT NULL,
            guest_id INTEGER, status TEXT NOT NULL DEFAULT 'waiting',
            match_id TEXT, created_at REAL NOT NULL, expires_at REAL NOT NULL,
            FOREIGN KEY(host_id) REFERENCES users(id),
            FOREIGN KEY(guest_id) REFERENCES users(id),
            FOREIGN KEY(match_id) REFERENCES matches(id)
        );
        CREATE INDEX IF NOT EXISTS idx_game_rooms_status_expiry ON game_rooms(status, expires_at);
        CREATE TABLE IF NOT EXISTS local_mafia_players (
            chat_id INTEGER NOT NULL, user_id INTEGER NOT NULL, name TEXT NOT NULL,
            role TEXT DEFAULT '', alive INTEGER DEFAULT 1,
            PRIMARY KEY(chat_id,user_id)
        );
        """)
        columns = {r["name"] for r in con.execute("PRAGMA table_info(users)").fetchall()}
        if "capitals_rating" not in columns:
            con.execute("ALTER TABLE users ADD COLUMN capitals_rating INTEGER NOT NULL DEFAULT 1000")
        con.commit()


def ensure_user(user_id: int, name: str, username: str = "") -> None:
    with closing(db()) as con:
        con.execute("""INSERT INTO users(id,name,username,created_at) VALUES(?,?,?,?)
        ON CONFLICT(id) DO UPDATE SET name=excluded.name, username=excluded.username""",
        (user_id, name[:80], username[:80], time.time()))
        con.commit()


def get_user(user_id: int) -> dict[str, Any]:
    with closing(db()) as con:
        row = con.execute("SELECT * FROM users WHERE id=?", (user_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Профиль не найден")
    return dict(row)


def update_user_result(user_id: int, won: bool, game: str) -> None:
    rating_col = "mafia_rating" if game == "mafia" else "capitals_rating" if game in GEO_MODES or game == "capitals" else "words_rating"
    with closing(db()) as con:
        con.execute(f"UPDATE users SET xp=xp+?, wins=wins+?, losses=losses+?, {rating_col}={rating_col}+? WHERE id=?",
                    (30 if won else 10, 1 if won else 0, 0 if won else 1, 18 if won else -8, user_id))
        con.commit()

# -------------------------- Telegram auth ----------------------------------
def verify_init_data(init_data: str) -> dict[str, Any]:
    if DEV_MODE and not init_data:
        return {"id": 900000001, "first_name": "Demo", "username": "demo"}
    if not BOT_TOKEN or not init_data:
        raise HTTPException(401, "Откройте приложение через Telegram")
    try:
        parsed = parse_qsl(init_data, keep_blank_values=True, strict_parsing=True)
        # Reject duplicate keys: converting directly to dict would silently accept ambiguity.
        if len({key for key, _ in parsed}) != len(parsed):
            raise ValueError("duplicate init data key")
        pairs = dict(parsed)
        received_hash = pairs.pop("hash")
        # Telegram may include an Ed25519 signature alongside hash; it is not part
        # of the HMAC data-check string.
        pairs.pop("signature", None)
        auth_date = int(pairs.get("auth_date", "0"))
        now = time.time()
        if auth_date <= 0 or auth_date > now + 60 or now - auth_date > 86400:
            raise ValueError("expired or future auth_date")
        data_check = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
        secret = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        calculated = hmac.new(secret, data_check.encode(), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calculated, received_hash):
            raise ValueError("bad hash")
        user = json.loads(pairs["user"])
        if not isinstance(user, dict) or not isinstance(user.get("id"), int) or user["id"] <= 0:
            raise ValueError("invalid user")
        return user
    except Exception:
        raise HTTPException(401, "Не удалось проверить авторизацию Telegram")


async def current_user(x_telegram_init_data: str | None, x_demo_user: str | None = None) -> dict[str, Any]:
    if DEV_MODE and x_demo_user:
        uid = int(x_demo_user)
        user = {"id": uid, "first_name": f"Игрок {uid % 1000}", "username": "demo"}
    else:
        user = verify_init_data(x_telegram_init_data or "")
    uid = int(user["id"])
    name = user.get("first_name", "Игрок")
    if user.get("last_name"):
        name += " " + user["last_name"]
    ensure_user(uid, name, user.get("username", ""))
    return {"id": uid, "name": name, "username": user.get("username", "")}

# ---------------------------- Word engine ----------------------------------
SEED_WORDS = ["КОМЕТА", "РАДУГА", "МАШИНА", "КНИГА", "СОБАКА", "МОРЕ", "ЛАМПА"]
CAPITALS = {
    "Россия": ["москва"], "Франция": ["париж"], "Германия": ["берлин"], "Италия": ["рим"],
    "Испания": ["мадрид"], "Португалия": ["лиссабон"], "Австрия": ["вена"], "Польша": ["варшава"],
    "Чехия": ["прага"], "Венгрия": ["будапешт"], "Греция": ["афины"], "Норвегия": ["осло"],
    "Швеция": ["стокгольм"], "Финляндия": ["хельсинки"], "Дания": ["копенгаген"], "Ирландия": ["дублин"],
    "Великобритания": ["лондон"], "Исландия": ["рейкьявик"], "Украина": ["киев", "київ"], "Беларусь": ["минск"],
    "Турция": ["анкара"], "Грузия": ["тбилиси"], "Армения": ["ереван"], "Азербайджан": ["баку"],
    "Казахстан": ["астана"], "Узбекистан": ["ташкент"], "Китай": ["пекин"], "Япония": ["токио"],
    "Южная Корея": ["сеул"], "Индия": ["нью дели", "нью-дели"], "Таиланд": ["бангкок"], "Вьетнам": ["ханой"],
    "Египет": ["каир"], "Марокко": ["рабат"], "Кения": ["найроби"], "Эфиопия": ["аддис абеба"],
    "США": ["вашингтон"], "Канада": ["оттава"], "Мексика": ["мехико"], "Куба": ["гавана"],
    "Бразилия": ["бразилиа"], "Аргентина": ["буэнос айрес", "буэнос-айрес"], "Чили": ["сантьяго"],
    "Перу": ["лима"], "Австралия": ["канберра"], "Новая Зеландия": ["веллингтон"],
    "ОАЭ": ["абу даби", "абу-даби"], "Саудовская Аравия": ["эр рияд", "эр-рияд"], "Иран": ["тегеран"],
    "Ирак": ["багдад"], "Пакистан": ["исламабад"], "Непал": ["катманду"], "Шри-Ланка": ["шри джаяварденепура котте", "коломбо"]
}

# Geographic question packs. Keys are stable mode IDs; values map prompts to accepted answers.
CAPITALS.update({
    "Алжир": ["алжир"], "Ангола": ["луанда"], "Бенин": ["порто ново"], "Ботсвана": ["габороне"],
    "Буркина-Фасо": ["уагадугу"], "Бурунди": ["гитега"], "Габон": ["либревиль"], "Гамбия": ["банжул"],
    "Гана": ["аккра"], "Гвинея": ["конакри"], "Гвинея-Бисау": ["бисау"], "ДР Конго": ["киншаса"],
    "Замбия": ["лусака"], "Зимбабве": ["хараре"], "Камерун": ["яунде"], "Либерия": ["монровия"],
    "Ливия": ["триполи"], "Маврикий": ["порт луи"], "Мадагаскар": ["антананариву"], "Малави": ["лилонгве"],
    "Мали": ["бамако"], "Мозамбик": ["мапуту"], "Намибия": ["виндхук"], "Нигер": ["ниамей"],
    "Нигерия": ["абуджа"], "Руанда": ["кигали"], "Сенегал": ["дакар"], "Сомали": ["могадишо"],
    "Судан": ["хартум"], "Танзания": ["додома"], "Того": ["ломе"], "Тунис": ["тунис"],
    "Уганда": ["кампала"], "ЦАР": ["банги"], "Чад": ["нджамена"], "ЮАР": ["претория", "кейптаун", "блумфонтейн"]
})
EUROPE_COUNTRIES = set("""Россия Франция Германия Италия Испания Португалия Австрия Польша Чехия Венгрия Греция Норвегия Швеция Финляндия Дания Ирландия Великобритания Исландия Украина Беларусь""".split()) | {"Бельгия","Нидерланды","Швейцария","Румыния","Болгария","Сербия","Хорватия","Словения","Словакия","Литва","Латвия","Эстония","Молдова","Албания","Черногория","Северная Македония","Босния и Герцеговина","Люксембург","Мальта","Кипр","Монако","Андорра","Сан-Марино","Лихтенштейн"}
CAPITALS.update({
    "Бельгия":["брюссель"],"Нидерланды":["амстердам"],"Швейцария":["берн"],"Румыния":["бухарест"],"Болгария":["софия"],
    "Сербия":["белград"],"Хорватия":["загреб"],"Словения":["любляна"],"Словакия":["братислава"],"Литва":["вильнюс"],
    "Латвия":["рига"],"Эстония":["таллин"],"Молдова":["кишинев"],"Албания":["тирана"],"Черногория":["подгорица"],
    "Северная Македония":["скопье"],"Босния и Герцеговина":["сараево"],"Люксембург":["люксембург"],"Мальта":["валлетта"],
    "Кипр":["никосия"],"Монако":["монако"],"Андорра":["андорра ла велла"],"Сан-Марино":["сан марино"],"Лихтенштейн":["вадус"]
})
AFRICA_COUNTRIES = set("""Алжир Ангола Бенин Ботсвана Буркина-Фасо Бурунди Габон Гамбия Гана Гвинея Гвинея-Бисау ДР Конго Замбия Зимбабве Камерун Кения Либерия Ливия Маврикий Мадагаскар Малави Мали Марокко Мозамбик Намибия Нигер Нигерия Руанда Сенегал Сомали Судан Танзания Того Тунис Уганда ЦАР Чад ЮАР Египет Эфиопия""".split())
RUSSIAN_CITIES = {
    "Москва":"Москва","Санкт-Петербург":"Санкт-Петербург","Казань":"Татарстан","Набережные Челны":"Татарстан","Уфа":"Башкортостан","Стерлитамак":"Башкортостан",
    "Екатеринбург":"Свердловская область","Нижний Тагил":"Свердловская область","Челябинск":"Челябинская область","Магнитогорск":"Челябинская область",
    "Пермь":"Пермский край","Сочи":"Краснодарский край","Краснодар":"Краснодарский край","Новороссийск":"Краснодарский край","Ростов-на-Дону":"Ростовская область",
    "Таганрог":"Ростовская область","Волгоград":"Волгоградская область","Астрахань":"Астраханская область","Самара":"Самарская область","Тольятти":"Самарская область",
    "Саратов":"Саратовская область","Пенза":"Пензенская область","Ульяновск":"Ульяновская область","Ижевск":"Удмуртия","Йошкар-Ола":"Марий Эл",
    "Чебоксары":"Чувашия","Киров":"Кировская область","Нижний Новгород":"Нижегородская область","Оренбург":"Оренбургская область","Тюмень":"Тюменская область",
    "Сургут":"Ханты-Мансийский АО","Ханты-Мансийск":"Ханты-Мансийский АО","Салехард":"Ямало-Ненецкий АО","Новосибирск":"Новосибирская область",
    "Омск":"Омская область","Томск":"Томская область","Кемерово":"Кемеровская область","Новокузнецк":"Кемеровская область","Красноярск":"Красноярский край",
    "Иркутск":"Иркутская область","Улан-Удэ":"Бурятия","Чита":"Забайкальский край","Якутск":"Якутия","Владивосток":"Приморский край",
    "Хабаровск":"Хабаровский край","Благовещенск":"Амурская область","Южно-Сахалинск":"Сахалинская область","Петропавловск-Камчатский":"Камчатский край",
    "Мурманск":"Мурманская область","Архангельск":"Архангельская область","Вологда":"Вологодская область","Ярославль":"Ярославская область",
    "Кострома":"Костромская область","Иваново":"Ивановская область","Владимир":"Владимирская область","Рязань":"Рязанская область",
    "Тула":"Тульская область","Калуга":"Калужская область","Брянск":"Брянская область","Курск":"Курская область","Белгород":"Белгородская область"
}
WORLD_CITIES = {
    "Нью-Йорк":"США","Лос-Анджелес":"США","Чикаго":"США","Торонто":"Канада","Ванкувер":"Канада","Мехико":"Мексика",
    "Рио-де-Жанейро":"Бразилия","Сан-Паулу":"Бразилия","Буэнос-Айрес":"Аргентина","Лондон":"Великобритания","Манчестер":"Великобритания",
    "Париж":"Франция","Марсель":"Франция","Берлин":"Германия","Мюнхен":"Германия","Гамбург":"Германия","Мадрид":"Испания","Барселона":"Испания",
    "Рим":"Италия","Милан":"Италия","Амстердам":"Нидерланды","Брюссель":"Бельгия","Цюрих":"Швейцария","Вена":"Австрия","Прага":"Чехия",
    "Варшава":"Польша","Стокгольм":"Швеция","Осло":"Норвегия","Хельсинки":"Финляндия","Афины":"Греция","Стамбул":"Турция","Анкара":"Турция",
    "Каир":"Египет","Кейптаун":"ЮАР","Найроби":"Кения","Лагос":"Нигерия","Касабланка":"Марокко","Дубай":"ОАЭ","Тель-Авив":"Израиль",
    "Тегеран":"Иран","Карачи":"Пакистан","Мумбаи":"Индия","Дели":"Индия","Дакка":"Бангладеш","Бангкок":"Таиланд","Ханой":"Вьетнам",
    "Хошимин":"Вьетнам","Сингапур":"Сингапур","Куала-Лумпур":"Малайзия","Джакарта":"Индонезия","Манила":"Филиппины","Сеул":"Южная Корея",
    "Токио":"Япония","Осака":"Япония","Пекин":"Китай","Шанхай":"Китай","Гонконг":"Китай","Сидней":"Австралия","Мельбурн":"Австралия",
    "Окленд":"Новая Зеландия"
}
GEO_MODES = {
    "capitals_world": ("Столицы мира", "Назовите столицу страны", CAPITALS),
    "capitals_europe": ("Столицы Европы", "Назовите столицу страны Европы", {k:v for k,v in CAPITALS.items() if k in EUROPE_COUNTRIES}),
    "capitals_africa": ("Столицы Африки", "Назовите столицу страны Африки", {k:v for k,v in CAPITALS.items() if k in AFRICA_COUNTRIES}),
    "cities_russia": ("Города России", "В каком регионе находится город", RUSSIAN_CITIES),
    "cities_world": ("Города мира", "В какой стране находится город", WORLD_CITIES),
}
# Keep legacy queue IDs working while routing new geography modes through the same engine.
GEO_MODES["capitals"] = GEO_MODES["capitals_world"]

FALLBACK_WORDS = set(("абажур автобус автор акула апельсин арбуз бабочка банан берег береза билет бинокль "
"бобр бумага велосипед ветер вечер вишня волк ворона город гора гриб груша дерево дождь дорога "
"дружба ёж животное журнал забор завод задача звезда зебра земля зеркало зима зонт игра игла "
"изба история кабан кабина капуста карандаш картина карта кастрюля кот кошка корабль корова "
"корона космос кровать кролик крыша курица лампа ласточка лев лес лимон лиса лодка лошадь магазин "
"майка мак малина машина медведь мел море мост мышь мяч народ нос нога облако огонь огурец "
"окно олень орех остров осень пальто пар парта песок песня петух пила письмо планета платье "
"площадь подушка поезд поле полка помидор порт портрет посуда праздник пруд птица пчела работа "
"рак ракета река робот роза рыба рынок сахар самолет сапог светофор сердце сирень слово собака "
"солнце сосна столица стена стол страна сумка сыр табурет телефон тигр тетрадь торт трава трамвай "
"туман тыква улица урок утка учитель фабрика флаг фонарь футбол хвост хлеб цвет цветок цепь чай "
"человек чемодан черепаха черника часы чайник шар школа шоколад шоссе щука экран электричество "
"яблоко ягода якорь яма ящерица заказ" ).split())
# Глагольные формы намеренно исключены из словаря.


def normalize_word(word: str) -> str:
    return re.sub(r"[^а-яё]", "", word.lower().replace("ё", "е"))


def valid_word(word: str) -> bool:
    w = normalize_word(word)
    if len(w) < 2:
        return False
    if MORPH is None:
        # Without morphology, accept only the curated noun list; never let wordfreq
        # silently re-admit verbs when the dictionary is unavailable.
        return w in FALLBACK_WORDS
    try:
        parsed = MORPH.parse(w)
        if not parsed:
            return w in FALLBACK_WORDS
        if parsed[0].tag.POS in {"VERB", "INFN", "PRTF", "PRTS", "GRND"}:
            return False
    except Exception:
        return w in FALLBACK_WORDS
    if zipf_frequency:
        try:
            return zipf_frequency(w, "ru") >= 1.7 or w in FALLBACK_WORDS
        except Exception:
            pass
    return w in FALLBACK_WORDS


def apply_chat_word_state(state: dict[str, Any], user_id: int, word: str, display_name: str) -> str | None:
    word = normalize_word(word)
    if not valid_word(word):
        return "Такое слово не найдено. Нужны существительные или другие не-глагольные слова."
    if word in state.get("used", []):
        return "Это слово уже использовали в этой партии."
    if state.get("last_user") == user_id:
        return "Подожди, пока другой участник сделает ход."
    expected = next_letter(state["word"]).lower()
    if not word.startswith(expected):
        return f"Нужно слово на букву {expected.upper()}."
    state["word"] = word
    state.setdefault("used", []).append(word)
    state.setdefault("scores", {})[str(user_id)] = state.get("scores", {}).get(str(user_id), 0) + len(word)
    state.setdefault("history", []).append({"user": user_id, "name": display_name, "word": word})
    state["last_user"] = user_id
    state["round"] = state.get("round", 1) + 1
    return None


def apply_chat_capitals_state(state: dict[str, Any], user_id: int, answer: str, display_name: str) -> tuple[bool, str]:
    accepted = [normalize_capital(x) for x in CAPITALS.get(state["country"], [])]
    if normalize_capital(answer) not in accepted:
        return False, ""
    country = state["country"]
    state.setdefault("scores", {})[str(user_id)] = state.get("scores", {}).get(str(user_id), 0) + 1
    state.setdefault("history", []).append({"user": user_id, "name": display_name, "country": country, "answer": answer})
    state.setdefault("used", []).append(country)
    remaining = [c for c in CAPITALS if c not in state["used"]]
    state["round"] = state.get("round", 1) + 1
    if remaining:
        state["country"] = random.choice(remaining)
        return True, f"🌍 Верно, {html.escape(display_name)}! <b>{html.escape(country)}</b> — <b>{html.escape(answer)}</b>.\nСледующая страна: <b>{html.escape(state['country'])}</b>."
    return True, "🏁 Все страны пройдены! Игра окончена."

def next_letter(word: str) -> str:
    for ch in reversed(normalize_word(word)):
        if ch not in "ьъы":
            return ch.upper()
    return "А"


def normalize_capital(value: str) -> str:
    return re.sub(r"[^а-яёa-z]", "", value.lower().replace("ё", "е"))


def new_geo_state(player_ids: list[int], mode: str) -> dict[str, Any]:
    title, prompt_label, bank = GEO_MODES[mode]
    question = random.choice(list(bank))
    return {"players": player_ids, "mode": mode, "mode_title": title, "prompt_label": prompt_label,
            "question": question, "answers": bank[question], "used": [question],
            "scores": {str(x): 0 for x in player_ids}, "history": [], "round": 1, "turn": 0,
            "deadline": time.time() + TURN_SECONDS, "finished": False, "winner": None}


def new_words_state(player_ids: list[int]) -> dict[str, Any]:
    first = random.choice(SEED_WORDS)
    return {"players": player_ids, "round": 1, "turn": 0, "word": first,
            "used": [normalize_word(first)], "scores": {str(x): 0 for x in player_ids},
            "history": [], "deadline": time.time() + TURN_SECONDS, "finished": False,
            "winner": None, "last_message": "Начальное слово"}

# --------------------------- Matchmaking -----------------------------------
def ensure_global_words_match(con: sqlite3.Connection) -> str:
    row = con.execute("SELECT match_id FROM global_games WHERE game='words'").fetchone()
    if row:
        match = con.execute("SELECT id,status FROM matches WHERE id=?", (row["match_id"],)).fetchone()
        if match and match["status"] == "active":
            return str(row["match_id"])
        con.execute("DELETE FROM global_games WHERE game='words'")
    mid = uuid.uuid4().hex[:12]
    first = random.choice(SEED_WORDS)
    state = {"global_mode": True, "players": [], "round": 1, "turn": 0, "word": first,
             "used": [normalize_word(first)], "scores": {}, "history": [], "deadline": None,
             "finished": False, "winner": None, "last_user": None}
    now = time.time()
    con.execute("INSERT INTO matches(id,game,status,state,created_at,updated_at) VALUES(?,?,?,?,?,?)",
                (mid, "words", "active", json.dumps(state, ensure_ascii=False), now, now))
    con.execute("INSERT INTO global_games(game,match_id) VALUES('words',?)", (mid,))
    return mid


def add_global_player(con: sqlite3.Connection, match_id: str, user_id: int) -> dict[str, Any]:
    row = con.execute("SELECT state FROM matches WHERE id=? AND status='active'", (match_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Общая игра сейчас недоступна")
    state = json.loads(row["state"])
    if user_id not in state["players"]:
        state["players"].append(user_id)
        state["scores"][str(user_id)] = 0
        con.execute("INSERT OR IGNORE INTO match_players(match_id,user_id,seat) VALUES(?,?,?)",
                    (match_id, user_id, len(state["players"]) - 1))
        con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?",
                    (json.dumps(state, ensure_ascii=False), time.time(), match_id))
    return state


def create_match(con: sqlite3.Connection, game: str, players: list[int]) -> str:
    mid = uuid.uuid4().hex[:12]
    if game == "words":
        state = new_words_state(players)
    elif game in GEO_MODES:
        state = new_geo_state(players, game)
    else:
        state = new_mafia_state(players)
    now = time.time()
    con.execute("INSERT INTO matches(id,game,status,state,created_at,updated_at) VALUES(?,?,?,?,?,?)",
                (mid, game, "active", json.dumps(state, ensure_ascii=False), now, now))
    for seat, uid in enumerate(players):
        if uid > 0:  # Negative IDs are reserved for built-in bots, not Telegram accounts.
            con.execute("INSERT INTO match_players(match_id,user_id,seat) VALUES(?,?,?)", (mid, uid, seat))
    return mid


def new_mafia_state(players: list[int]) -> dict[str, Any]:
    ids = players[:]
    random.shuffle(ids)
    roles = {str(uid): "мирный" for uid in ids}
    roles[str(ids[0])] = "мафия"
    roles[str(ids[1])] = "доктор"
    roles[str(ids[2])] = "детектив"
    return {"players": players, "roles": roles, "alive": players[:], "phase": "night", "round": 1,
            "night": {}, "votes": {}, "log": ["Игра началась. Наступает первая ночь."],
            "deadline": time.time() + 60, "finished": False, "winner": None}


def maybe_make_matches(con: sqlite3.Connection, game: str) -> None:
    # Drop abandoned queue entries so offline clients cannot block matchmaking forever.
    con.execute("DELETE FROM queues WHERE joined_at < ?", (time.time() - 900,))
    rows = con.execute("SELECT user_id,joined_at FROM queues WHERE game=? ORDER BY joined_at", (game,)).fetchall()
    if game == "words" or game in GEO_MODES:
        size = 2
        while len(rows) >= size:
            chosen = [int(r["user_id"]) for r in rows[:size]]
            for uid in chosen:
                con.execute("DELETE FROM queues WHERE game=? AND user_id=?", (game, uid))
            create_match(con, game, chosen)
            rows = rows[size:]
    else:
        while len(rows) >= MIN_MAFIA_PLAYERS:
            oldest = float(rows[0]["joined_at"])
            if len(rows) < MAX_MAFIA_PLAYERS and time.time() - oldest < 12:
                break
            chosen = [int(r["user_id"]) for r in rows[:MAX_MAFIA_PLAYERS]]
            if len(chosen) < MIN_MAFIA_PLAYERS:
                break
            for uid in chosen:
                con.execute("DELETE FROM queues WHERE game=? AND user_id=?", (game, uid))
            create_match(con, game, chosen)
            rows = rows[len(chosen):]


def active_match_for(con: sqlite3.Connection, uid: int, game: str | None = None):
    q = "SELECT m.* FROM matches m JOIN match_players p ON p.match_id=m.id WHERE p.user_id=? AND m.status='active'"
    args: list[Any] = [uid]
    if game:
        q += " AND m.game=?"
        args.append(game)
    q += " ORDER BY m.created_at DESC LIMIT 1"
    return con.execute(q, args).fetchone()

# ----------------------------- Match logic ---------------------------------
def finish_match(con: sqlite3.Connection, row: sqlite3.Row, state: dict[str, Any], winner: int | None):
    state["finished"] = True
    state["winner"] = winner
    state["deadline"] = None
    winning_team = None
    if row["game"] == "mafia" and winner is not None:
        winning_team = "mafia" if state.get("roles", {}).get(str(winner)) == "мафия" else "town"
    state["winning_team"] = winning_team
    con.execute("UPDATE matches SET status='finished',state=?,updated_at=? WHERE id=?",
                (json.dumps(state, ensure_ascii=False), time.time(), row["id"]))
    rating_col = {"words": "words_rating", "capitals": "capitals_rating", "capitals_world": "capitals_rating", "capitals_europe": "capitals_rating", "capitals_africa": "capitals_rating", "cities_russia": "capitals_rating", "cities_world": "capitals_rating", "mafia": "mafia_rating"}.get(row["game"], "words_rating")
    solo_match = any(int(uid) < 0 for uid in state.get("players", []))
    for uid in state.get("players", []):
        if int(uid) <= 0:
            continue
        if solo_match:
            con.execute("UPDATE users SET xp=xp+10 WHERE id=?", (int(uid),))
            continue
        if row["game"] == "mafia" and winning_team:
            is_mafia = state.get("roles", {}).get(str(uid)) == "мафия"
            won = is_mafia if winning_team == "mafia" else not is_mafia
        else:
            won = int(uid) == winner
        con.execute(f"UPDATE users SET xp=xp+?, wins=wins+?, losses=losses+?, {rating_col}={rating_col}+? WHERE id=?",
                    (30 if won else 10, 1 if won else 0, 0 if won else 1, 18 if won else -8, int(uid)))


def resolve_mafia(con: sqlite3.Connection, row: sqlite3.Row, state: dict[str, Any]):
    alive = state["alive"]
    roles = state["roles"]
    if state["phase"] == "night":
        actions = state.get("night", {})
        mafia_target = actions.get("kill")
        doctor_target = actions.get("heal")
        detective_target = actions.get("investigate")
        if mafia_target and mafia_target != doctor_target and mafia_target in alive:
            alive.remove(mafia_target)
            state["log"].append(f"Ночью погиб игрок {mafia_target}.")
        else:
            state["log"].append("Ночь прошла без потерь.")
        if detective_target and detective_target in roles:
            detective_id = next((int(uid) for uid, role in roles.items() if role == "детектив"), None)
            if detective_id is not None:
                state.setdefault("private_results", {})[str(detective_id)] = (
                    f"Проверка: игрок {detective_target} — " + roles[str(detective_target)]
                )
        mafia_alive = sum(1 for x in alive if roles[str(x)] == "мафия")
        town_alive = len(alive) - mafia_alive
        if mafia_alive == 0:
            finish_match(con, row, state, next((x for x in state["players"] if roles[str(x)] != "мафия"), None))
            return
        if mafia_alive >= town_alive:
            finish_match(con, row, state, next((x for x in state["players"] if roles[str(x)] == "мафия"), None))
            return
        state["phase"] = "day"
        state["votes"] = {}
        state["deadline"] = time.time() + 60
        state["log"].append("Наступил день. Обсудите и проголосуйте.")
    else:
        votes = state.get("votes", {})
        counts: dict[str, int] = {}
        for target in votes.values():
            counts[str(target)] = counts.get(str(target), 0) + 1
        if counts:
            highest = max(counts.values())
            leaders = [int(k) for k, v in counts.items() if v == highest]
            if len(leaders) == 1 and leaders[0] in alive:
                eliminated = leaders[0]
                alive.remove(eliminated)
                state["log"].append(f"Голосованием исключён игрок {eliminated}.")
            else:
                state["log"].append("Голоса разделились. Никто не исключён.")
        else:
            state["log"].append("Голосование пропущено.")
        mafia_alive = sum(1 for x in alive if roles[str(x)] == "мафия")
        town_alive = len(alive) - mafia_alive
        if mafia_alive == 0:
            finish_match(con, row, state, next((x for x in state["players"] if roles[str(x)] != "мафия"), None))
            return
        if mafia_alive >= town_alive:
            finish_match(con, row, state, next((x for x in state["players"] if roles[str(x)] == "мафия"), None))
            return
        state["phase"] = "night"
        state["round"] += 1
        state["night"] = {}
        state["deadline"] = time.time() + 60
        state["log"].append("Наступила ночь. Роли выполняют свои действия.")


def apply_word_bot_turn(state: dict[str, Any]) -> None:
    """Play one deterministic, dictionary-backed bot turn without an external AI."""
    if state.get("finished") or state["players"][state["turn"]] >= 0:
        return
    required = next_letter(state["word"]).lower()
    candidates = sorted({normalize_word(w) for w in FALLBACK_WORDS
                         if normalize_word(w).startswith(required) and valid_word(w)})
    if not candidates:
        winner = next((int(uid) for uid in state["players"] if int(uid) > 0), None)
        state["finished"] = True
        state["winner"] = winner
        state["deadline"] = None
        return
    difficulty = state.get("bot_difficulty", "medium")
    if difficulty == "hard":
        word = max(candidates, key=lambda w: (len(w), w))
    elif difficulty == "medium":
        long_words = [w for w in candidates if len(w) >= 5]
        word = random.choice(long_words or candidates)
    else:
        word = random.choice(candidates)
    state["word"] = word
    state["used"].append(word)
    state["scores"]["-1"] = state["scores"].get("-1", 0) + len(word)
    state["history"].append({"user": -1, "name": "GAMEHUB Бот", "word": word})
    state["round"] += 1
    state["turn"] = 0
    state["deadline"] = time.time() + TURN_SECONDS
    if state["round"] > 12:
        state["winner"] = max(state["players"], key=lambda uid: state["scores"].get(str(uid), 0))
        state["finished"] = True
        state["deadline"] = None


def apply_geo_bot_turn(state: dict[str, Any], game: str) -> None:
    """Resolve the built-in opponent's turn locally; no external AI/API is used."""
    if state.get("finished") or state["players"][state["turn"]] >= 0:
        return
    bank = GEO_MODES[game][2]
    question = state["question"]
    answers = state["answers"]
    difficulty = state.get("bot_difficulty", "medium")
    accuracy = {"easy": 0.58, "medium": 0.78, "hard": 0.94}.get(difficulty, 0.78)
    correct = random.random() < accuracy
    answer = random.choice(answers) if correct else "Пропуск"
    if correct:
        state["scores"]["-1"] = state["scores"].get("-1", 0) + 1
    state["history"].append({"user": -1, "name": "GAMEHUB Бот", "question": question, "answer": answer, "correct": correct, "expected": answers[0]})
    state["used"].append(question)
    state["round"] += 1
    remaining = [q for q in bank if q not in state["used"]]
    if state["round"] > 10 or not remaining:
        winner = max(state["players"], key=lambda x: state["scores"].get(str(x), 0))
        state["finished"] = True
        state["winner"] = winner
        state["deadline"] = None
    else:
        state["question"] = random.choice(remaining)
        state["answers"] = bank[state["question"]]
        state["turn"] = 0
        state["deadline"] = time.time() + TURN_SECONDS


def public_match_state(state: dict[str, Any], uid: int, game: str) -> dict[str, Any]:
    result = dict(state)
    result["me"] = uid
    if game == "mafia":
        role = state["roles"].get(str(uid), "")
        result["my_role"] = role
        result["private_result"] = state.get("private_results", {}).get(str(uid))
        result["players_view"] = [{"id": x, "name": user_name(x), "alive": x in state["alive"],
                                   "role": state["roles"].get(str(x)) if state["finished"] or x == uid or x not in state["alive"] else None}
                                  for x in state["players"]]
        result.pop("roles", None)
        result.pop("night", None)
        result.pop("votes", None)
        result.pop("private_results", None)
    else:
        result["player_names"] = {str(x): ("GAMEHUB Бот" if int(x) < 0 else user_name(x)) for x in state["players"]}
    return result


def user_name(uid: int) -> str:
    if int(uid) < 0:
        return "GAMEHUB Бот"
    with closing(db()) as con:
        row = con.execute("SELECT name FROM users WHERE id=?", (uid,)).fetchone()
    return row["name"] if row else f"Игрок {uid}"

# ------------------------------ API ----------------------------------------
class QueueRequest(BaseModel):
    game: str
    difficulty: str = "medium"

class ActionRequest(BaseModel):
    action: str
    value: str | int | None = None

class RoomCreateRequest(BaseModel):
    game: str

class RoomJoinRequest(BaseModel):
    code: str


@app.get("/health")
def health():
    return {"ok": True, "service": "gamehub"}


@app.get("/", response_class=HTMLResponse)
def index():
    return HTMLResponse(HTML)


@app.get("/api/me")
async def api_me(x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    profile = get_user(user["id"])
    return {"user": user, "profile": profile}


@app.get("/api/lobby")
async def api_lobby(x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        counts = {}
        for game in ("words", *GEO_MODES.keys(), "mafia"):
            queued = con.execute("SELECT COUNT(*) n FROM queues WHERE game=?", (game,)).fetchone()["n"]
            active = con.execute("SELECT COUNT(*) n FROM matches WHERE game=? AND status='active'", (game,)).fetchone()["n"]
            playing = con.execute("SELECT COUNT(*) n FROM match_players p JOIN matches m ON m.id=p.match_id WHERE m.game=? AND m.status='active'", (game,)).fetchone()["n"]
            counts[game] = {"queued": queued, "matches": active, "playing": playing}
        return counts


@app.post("/api/solo/start")
async def api_solo_start(payload: QueueRequest, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    game = payload.game
    if game != "words" and game not in GEO_MODES:
        raise HTTPException(400, "Этот режим пока нельзя запустить с ботом")
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = active_match_for(con, user["id"])
        if existing:
            return {"status": "matched", "match_id": existing["id"], "game": existing["game"]}
        con.execute("DELETE FROM queues WHERE user_id=?", (user["id"],))
        con.execute("UPDATE game_rooms SET status='cancelled' WHERE host_id=? AND status='waiting'", (user["id"],))
        mid = create_match(con, game, [user["id"], -1])
        row = con.execute("SELECT * FROM matches WHERE id=?", (mid,)).fetchone()
        state = json.loads(row["state"])
        difficulty = payload.difficulty if payload.difficulty in ("easy", "medium", "hard") else "medium"
        state["bot_difficulty"] = difficulty
        state["solo"] = True
        con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?", (json.dumps(state, ensure_ascii=False), time.time(), mid))
        con.commit()
    return {"status": "matched", "match_id": mid, "game": game}


@app.post("/api/rooms/create")
async def api_room_create(payload: RoomCreateRequest, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    if payload.game != "words" and payload.game not in GEO_MODES:
        raise HTTPException(400, "Комнаты доступны для дуэлей: Слова и география")
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        if active_match_for(con, user["id"]):
            raise HTTPException(409, "Сначала завершите текущий матч")
        con.execute("DELETE FROM queues WHERE user_id=?", (user["id"],))
        con.execute("DELETE FROM game_rooms WHERE status='waiting' AND expires_at<?", (time.time(),))
        con.execute("UPDATE game_rooms SET status='cancelled' WHERE host_id=? AND status='waiting'", (user["id"],))
        code = None
        for _ in range(10):
            candidate = "".join(random.choices("ABCDEFGHJKLMNPQRSTUVWXYZ23456789", k=6))
            if not con.execute("SELECT 1 FROM game_rooms WHERE code=?", (candidate,)).fetchone():
                code = candidate
                break
        if not code:
            raise HTTPException(503, "Не удалось создать код комнаты. Попробуйте ещё раз.")
        now = time.time()
        con.execute("INSERT INTO game_rooms(code,game,host_id,status,created_at,expires_at) VALUES(?,?,?,'waiting',?,?)",
                    (code, payload.game, user["id"], now, now + 1800))
        con.commit()
    return {"status": "waiting", "code": code, "game": payload.game, "expires_in": 1800}


@app.post("/api/rooms/join")
async def api_room_join(payload: RoomJoinRequest, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    code = re.sub(r"[^A-Z0-9]", "", payload.code.upper())[:6]
    if len(code) != 6:
        raise HTTPException(400, "Введите шестизначный код комнаты")
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        room = con.execute("SELECT * FROM game_rooms WHERE code=?", (code,)).fetchone()
        if not room or room["status"] != "waiting" or room["expires_at"] < time.time():
            raise HTTPException(404, "Комната не найдена или срок её действия истёк")
        if int(room["host_id"]) == user["id"]:
            raise HTTPException(400, "Нельзя присоединиться к собственной комнате с того же аккаунта")
        if active_match_for(con, user["id"]):
            raise HTTPException(409, "Сначала завершите текущий матч")
        if active_match_for(con, int(room["host_id"])):
            con.execute("UPDATE game_rooms SET status='cancelled' WHERE code=?", (code,))
            con.commit()
            raise HTTPException(409, "Создатель комнаты уже начал другую игру")
        con.execute("DELETE FROM queues WHERE user_id IN (?,?)", (int(room["host_id"]), user["id"]))
        mid = create_match(con, room["game"], [int(room["host_id"]), user["id"]])
        con.execute("UPDATE game_rooms SET guest_id=?,status='started',match_id=? WHERE code=? AND status='waiting'",
                    (user["id"], mid, code))
        con.commit()
    await broadcast_match(mid)
    return {"status": "matched", "match_id": mid, "game": room["game"]}


@app.get("/api/rooms/{code}")
async def api_room_status(code: str, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    code = re.sub(r"[^A-Z0-9]", "", code.upper())[:6]
    with closing(db()) as con:
        room = con.execute("SELECT * FROM game_rooms WHERE code=? AND host_id=?", (code, user["id"])).fetchone()
        if not room:
            raise HTTPException(404, "Комната не найдена")
        if room["status"] == "waiting" and room["expires_at"] < time.time():
            con.execute("UPDATE game_rooms SET status='expired' WHERE code=?", (code,))
            con.commit()
            return {"status": "expired"}
        return {"status": room["status"], "match_id": room["match_id"], "game": room["game"]}


@app.post("/api/rooms/{code}/cancel")
async def api_room_cancel(code: str, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    code = re.sub(r"[^A-Z0-9]", "", code.upper())[:6]
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        room = con.execute("SELECT * FROM game_rooms WHERE code=?", (code,)).fetchone()
        if not room:
            raise HTTPException(404, "Комната не найдена")
        if int(room["host_id"]) != user["id"]:
            raise HTTPException(403, "Только создатель комнаты может её закрыть")
        if room["status"] != "waiting":
            raise HTTPException(409, "Комната уже запущена или закрыта")
        con.execute("UPDATE game_rooms SET status='cancelled' WHERE code=?", (code,))
        con.commit()
    return {"status": "cancelled"}


@app.post("/api/queue/join")
async def queue_join(payload: QueueRequest, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    game = payload.game
    if game not in ("words", *GEO_MODES.keys(), "mafia"):
        raise HTTPException(400, "Неизвестная игра")
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = active_match_for(con, user["id"])
        if existing:
            return {"status": "matched", "match_id": existing["id"], "game": existing["game"]}
        con.execute("DELETE FROM queues WHERE user_id=?", (user["id"],))
        con.execute("UPDATE game_rooms SET status='cancelled' WHERE host_id=? AND status='waiting'", (user["id"],))
        con.execute("INSERT INTO queues(game,user_id,joined_at) VALUES(?,?,?)", (game, user["id"], time.time()))
        maybe_make_matches(con, game)
        con.commit()
        match = active_match_for(con, user["id"])
        if match:
            return {"status": "matched", "match_id": match["id"], "game": match["game"]}
        n = con.execute("SELECT COUNT(*) n FROM queues WHERE game=?", (game,)).fetchone()["n"]
        return {"status": "searching", "game": game, "queued": n}


@app.post("/api/queue/random")
async def queue_random(x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = active_match_for(con, user["id"])
        if existing:
            return {"status": "matched", "match_id": existing["id"], "game": existing["game"]}
        con.execute("DELETE FROM queues WHERE user_id=?", (user["id"],))
        con.execute("UPDATE game_rooms SET status='cancelled' WHERE host_id=? AND status='waiting'", (user["id"],))
        candidates = ["words", *GEO_MODES.keys(), "mafia"]
        counts = {}
        for game in candidates:
            n = con.execute("SELECT COUNT(*) n FROM queues WHERE game=?", (game,)).fetchone()["n"]
            counts[game] = n
        # Prefer modes where someone is already waiting; otherwise rotate through the full catalog.
        waiting = [g for g in candidates if counts[g] > 0]
        pool = waiting or candidates
        game = max(pool, key=lambda g: counts[g] / (4 if g == "mafia" else 1))
        con.execute("INSERT INTO queues(game,user_id,joined_at) VALUES(?,?,?)", (game, user["id"], time.time()))
        maybe_make_matches(con, game)
        con.commit()
        match = active_match_for(con, user["id"])
        if match:
            return {"status": "matched", "match_id": match["id"], "game": match["game"]}
        n = con.execute("SELECT COUNT(*) n FROM queues WHERE game=?", (game,)).fetchone()["n"]
        return {"status": "searching", "game": game, "queued": n}


@app.get("/api/queue/status")
async def queue_status(x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        match = active_match_for(con, user["id"])
        if match:
            return {"status": "matched", "match_id": match["id"], "game": match["game"]}
        queued = con.execute("SELECT game,joined_at FROM queues WHERE user_id=?", (user["id"],)).fetchone()
        if not queued:
            return {"status": "idle"}
        maybe_make_matches(con, queued["game"])
        con.commit()
        match = active_match_for(con, user["id"])
        if match:
            return {"status": "matched", "match_id": match["id"], "game": match["game"]}
        n = con.execute("SELECT COUNT(*) n FROM queues WHERE game=?", (queued["game"],)).fetchone()["n"]
        return {"status": "searching", "game": queued["game"], "queued": n}


@app.post("/api/queue/leave")
async def queue_leave(x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        con.execute("DELETE FROM queues WHERE user_id=?", (user["id"],))
        con.commit()
    return {"status": "left"}


@app.get("/api/match/{match_id}")
async def api_match(match_id: str, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        con.execute("BEGIN")
        row = con.execute("SELECT m.* FROM matches m JOIN match_players p ON p.match_id=m.id WHERE m.id=? AND p.user_id=?",
                          (match_id, user["id"])).fetchone()
        if not row:
            raise HTTPException(404, "Матч не найден")
        state = json.loads(row["state"])
        if row["status"] == "active" and state.get("deadline") and time.time() > state["deadline"]:
            if row["game"] == "words" or row["game"] in GEO_MODES:
                other = next((x for x in state["players"] if x != user["id"]), None)
                # Current turn player loses on timeout.
                loser = state["players"][state["turn"]]
                winner = next((x for x in state["players"] if x != loser), None)
                finish_match(con, row, state, winner)
            else:
                resolve_mafia(con, row, state)
                if not state.get("finished"):
                    con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?", (json.dumps(state, ensure_ascii=False), time.time(), match_id))
            con.commit()
            row = con.execute("SELECT * FROM matches WHERE id=?", (match_id,)).fetchone()
            state = json.loads(row["state"])
        return {"id": match_id, "game": row["game"], "status": row["status"], "updated_at": row["updated_at"], "state": public_match_state(state, user["id"], row["game"])}


@app.post("/api/match/{match_id}/action")
async def api_match_action(match_id: str, payload: ActionRequest, x_telegram_init_data: str | None = Header(default=None), x_demo_user: str | None = Header(default=None)):
    user = await current_user(x_telegram_init_data, x_demo_user)
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute("SELECT m.* FROM matches m JOIN match_players p ON p.match_id=m.id WHERE m.id=? AND p.user_id=?",
                          (match_id, user["id"])).fetchone()
        if not row:
            raise HTTPException(404, "Матч не найден")
        if row["status"] != "active":
            raise HTTPException(400, "Матч уже завершён")
        state = json.loads(row["state"])
        # Enforce deadlines at the mutation boundary, not only when clients poll state.
        if state.get("deadline") and time.time() > state["deadline"]:
            if row["game"] == "words" or row["game"] in GEO_MODES:
                loser = state["players"][state["turn"]]
                winner = next((x for x in state["players"] if x != loser), None)
                finish_match(con, row, state, winner)
            else:
                resolve_mafia(con, row, state)
                if not state.get("finished"):
                    con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?",
                                (json.dumps(state, ensure_ascii=False), time.time(), match_id))
            con.commit()
            await broadcast_match(match_id)
            raise HTTPException(409, "Время хода истекло. Состояние матча обновлено.")
        if row["game"] == "words":
            if payload.action != "word":
                raise HTTPException(400, "Неизвестное действие")
            if state.get("global_mode"):
                if user["id"] not in state["players"]:
                    raise HTTPException(403, "Сначала присоединитесь к общей игре")
                if state.get("last_user") == user["id"]:
                    raise HTTPException(409, "Дождитесь хода другого участника")
            elif state["players"][state["turn"]] != user["id"]:
                raise HTTPException(400, "Сейчас ход другого игрока")
            word = normalize_word(str(payload.value or ""))
            if not valid_word(word):
                raise HTTPException(400, "Такое слово не найдено в словаре")
            if word in state.get("used", []):
                raise HTTPException(409, "Это слово уже использовали в этой партии")
            expected = next_letter(state["word"]).lower()
            if not word.startswith(expected):
                raise HTTPException(400, f"Нужно слово на букву {expected.upper()}")
            state["word"] = word
            state["used"].append(word)
            state["scores"][str(user["id"])] += max(1, len(word))
            state["history"].append({"user": user["id"], "name": user_name(user["id"]), "word": word})
            state["last_user"] = user["id"]
            state["round"] += 1
            if state.get("global_mode"):
                state["turn"] = 0
                state["deadline"] = None
                con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?",
                            (json.dumps(state, ensure_ascii=False), time.time(), match_id))
            else:
                state["turn"] = (state["turn"] + 1) % len(state["players"])
                state["deadline"] = time.time() + TURN_SECONDS
            if not state.get("global_mode") and state["round"] > 12:
                winner = max(state["players"], key=lambda x: state["scores"][str(x)])
                finish_match(con, row, state, winner)
            elif not state.get("global_mode"):
                if state["players"][state["turn"]] < 0:
                    apply_word_bot_turn(state)
                if state.get("finished"):
                    finish_match(con, row, state, state["winner"])
                else:
                    con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?", (json.dumps(state, ensure_ascii=False), time.time(), match_id))
        elif row["game"] in GEO_MODES:
            if payload.action != "geo_answer":
                raise HTTPException(400, "Неизвестное действие")
            if state["players"][state["turn"]] != user["id"]:
                raise HTTPException(400, "Сейчас ход другого игрока")
            answer = normalize_capital(str(payload.value or ""))
            if not answer:
                raise HTTPException(400, "Введите ответ")
            accepted = [normalize_capital(x) for x in state["answers"]]
            correct = answer in accepted
            if correct:
                state["scores"][str(user["id"])] += 1
            state["history"].append({"user": user["id"], "name": user_name(user["id"]), "question": state["question"],
                                     "answer": str(payload.value).strip(), "correct": correct,
                                     "expected": state["answers"][0]}) 
            state["used"].append(state["question"])
            state["round"] += 1
            state["turn"] = (state["turn"] + 1) % len(state["players"])
            remaining = [c for c in GEO_MODES[row["game"]][2] if c not in state["used"]]
            if state["round"] > 10 or not remaining:
                winner = max(state["players"], key=lambda x: state["scores"].get(str(x), 0))
                finish_match(con, row, state, winner)
            else:
                state["question"] = random.choice(remaining)
                state["answers"] = GEO_MODES[row["game"]][2][state["question"]]
                state["deadline"] = time.time() + TURN_SECONDS
                if state["players"][state["turn"]] < 0:
                    apply_geo_bot_turn(state, row["game"])
                if state.get("finished"):
                    finish_match(con, row, state, state["winner"])
                else:
                    con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?", (json.dumps(state, ensure_ascii=False), time.time(), match_id))
        else:
            action = payload.action
            try:
                target = int(payload.value or 0)
            except (TypeError, ValueError):
                raise HTTPException(400, "Неверная цель")
            if target not in state["players"]:
                raise HTTPException(400, "Неверная цель")
            if user["id"] not in state["alive"]:
                raise HTTPException(400, "Вы выбыли")
            if target not in state["alive"]:
                raise HTTPException(400, "Игрок уже выбыл")
            role = state["roles"].get(str(user["id"]))
            if state["phase"] == "night":
                role_to_action = {"мафия": "kill", "доктор": "heal", "детектив": "investigate"}
                expected_action = role_to_action.get(role)
                if not expected_action or action != expected_action:
                    raise HTTPException(400, "Сейчас вам нельзя выполнять это действие")
                if target == user["id"] and action != "heal":
                    raise HTTPException(400, "Нельзя выбрать себя")
                state["night"][action] = target
                needed = {"kill", "heal", "investigate"}
                if needed.issubset(state["night"].keys()):
                    resolve_mafia(con, row, state)
            else:
                if action != "vote":
                    raise HTTPException(400, "Сейчас идёт дневное голосование")
                if target == user["id"]:
                    raise HTTPException(400, "Нельзя голосовать за себя")
                state["votes"][str(user["id"])] = target
                if len(state["votes"]) >= len(state["alive"]):
                    resolve_mafia(con, row, state)
            if state.get("finished"):
                # finish_match already persisted final state
                pass
            else:
                con.execute("UPDATE matches SET state=?,updated_at=? WHERE id=?", (json.dumps(state, ensure_ascii=False), time.time(), match_id))
        con.commit()
        updated = con.execute("SELECT * FROM matches WHERE id=?", (match_id,)).fetchone()
        state = json.loads(updated["state"])
        await broadcast_match(match_id)
        return {"ok": True, "status": updated["status"], "state": public_match_state(state, user["id"], updated["game"])}

# -------------------------- Telegram bot -----------------------------------
def webapp_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="🎮 Открыть GAMEHUB", web_app=WebAppInfo(url=PUBLIC_URL))]])


@dp.message(CommandStart())
async def start_cmd(message: Message):
    if message.from_user:
        ensure_user(message.from_user.id, message.from_user.full_name, message.from_user.username or "")
    await message.answer(
        "🎮 <b>GAMEHUB</b>\nИграй в слова, собирайся в Мафию и находи случайных соперников.\n\n"
        "Открой приложение или запусти игру прямо в группе.",
        reply_markup=webapp_keyboard(), parse_mode="HTML")


@dp.message(Command("games"))
async def games_cmd(message: Message):
    await message.answer("🎮 <b>GAMEHUB</b>\n/words — общая партия в слова в этом чате\n/capitals — столицы на скорость в этом чате\n/mafia — создать комнату Мафии\n/joinmafia — войти в комнату\n/players — список игроков и ID\n/startmafia — начать Мафию (от 5 игроков)\n/stopgame — остановить игру\n\nКомнаты и соло — в Mini App.", parse_mode="HTML", reply_markup=webapp_keyboard())

@dp.message(Command("words"))
async def words_cmd(message: Message):
    if not message.from_user:
        return
    if not message.chat or message.chat.type == "private":
        await message.answer("Публичная партия в слова запускается в групповом чате. Комнаты и соло доступны в Mini App.", reply_markup=webapp_keyboard())
        return
    ensure_user(message.from_user.id, message.from_user.full_name, message.from_user.username or "")
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = con.execute("SELECT game,state FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if existing:
            if existing["game"] != "words":
                con.rollback()
                await message.answer("В этом чате уже идёт другая игра. Сначала остановите её командой /stopgame.")
                return
            state = json.loads(existing["state"])
        else:
            first = random.choice(SEED_WORDS)
            state = {"owner": message.from_user.id, "word": first, "used": [normalize_word(first)],
                     "scores": {}, "history": [], "round": 1, "last_user": None, "created_at": time.time()}
            con.execute("INSERT INTO chat_games(chat_id,game,state,updated_at) VALUES(?,?,?,?)",
                        (message.chat.id, "words", json.dumps(state, ensure_ascii=False), time.time()))
        con.commit()
    await message.answer(f"🔤 <b>Публичная игра в слова!</b>\nНачальное слово: <b>{html.escape(state['word'].upper())}</b>\nСледующая буква: <b>{next_letter(state['word'])}</b>\n\nВсе играют в одной партии этого чата. Пиши существительное на нужную букву. Повторы и глаголы запрещены; два раза подряд ходить нельзя. /stopgame — остановить.", parse_mode="HTML")

@dp.message(Command("capitals"))
async def capitals_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        await message.answer("Игра в столицы запускается в групповом чате.")
        return
    country = random.choice(list(CAPITALS))
    state = {"country": country, "used": [country], "scores": {}, "history": [], "round": 1,
             "owner": message.from_user.id, "created_at": time.time()}
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = con.execute("SELECT game,state FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if existing:
            con.rollback()
            await message.answer("В этом чате уже идёт игра. Остановить её может создатель: /stopgame.")
            return
        con.execute("INSERT INTO chat_games(chat_id,game,state,updated_at) VALUES(?,?,?,?)",
                    (message.chat.id, "capitals", json.dumps(state, ensure_ascii=False), time.time()))
        con.commit()
    await message.answer(f"🌍 <b>Столицы на скорость!</b>\nНазовите столицу страны: <b>{html.escape(country)}</b>.\nКто первым ответит правильно — получает очко, и сразу появляется следующий вопрос. /stopgame — остановить.", parse_mode="HTML")

@dp.message(Command("mafia"))
async def mafia_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        await message.answer("Мафия запускается в группе. Глобальные комнаты доступны в Mini App.", reply_markup=webapp_keyboard())
        return
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        existing = con.execute("SELECT game FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if existing:
            await message.answer("В этом чате уже идёт игра. Сначала её должен завершить создатель: /stopgame.")
            return
        con.execute("DELETE FROM local_mafia_players WHERE chat_id=?", (message.chat.id,))
        con.execute("INSERT INTO local_mafia_players(chat_id,user_id,name) VALUES(?,?,?)",
                    (message.chat.id, message.from_user.id, message.from_user.full_name))
        state = {"phase": "lobby", "owner": message.from_user.id, "players": [message.from_user.id]}
        con.execute("INSERT INTO chat_games(chat_id,game,state,updated_at) VALUES(?,?,?,?) ON CONFLICT(chat_id) DO UPDATE SET game=excluded.game,state=excluded.state,updated_at=excluded.updated_at",
                    (message.chat.id, "mafia", json.dumps(state), time.time()))
        con.commit()
    await message.answer("🕵️ <b>Открыта комната Мафии!</b>\n/joinmafia — присоединиться\n/startmafia — начать (нужно минимум 5 игроков).\nКаждому игроку нужно сначала открыть бота в личке командой /start, чтобы получить роль.", parse_mode="HTML")


@dp.message(Command("joinmafia"))
async def join_mafia_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        return
    with closing(db()) as con:
        row = con.execute("SELECT state,game FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if not row or row["game"] != "mafia":
            await message.answer("Сначала создай комнату командой /mafia.")
            return
        state = json.loads(row["state"])
        if state.get("phase") != "lobby":
            await message.answer("Игра уже началась.")
            return
        exists = con.execute("SELECT 1 FROM local_mafia_players WHERE chat_id=? AND user_id=?", (message.chat.id, message.from_user.id)).fetchone()
        count = con.execute("SELECT COUNT(*) n FROM local_mafia_players WHERE chat_id=?", (message.chat.id,)).fetchone()["n"]
        if exists:
            await message.answer("Ты уже в комнате.")
            return
        if count >= MAX_MAFIA_PLAYERS:
            await message.answer("Комната заполнена (максимум 8 игроков).")
            return
        con.execute("INSERT INTO local_mafia_players(chat_id,user_id,name) VALUES(?,?,?)", (message.chat.id, message.from_user.id, message.from_user.full_name))
        state["players"].append(message.from_user.id)
        con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?", (json.dumps(state), time.time(), message.chat.id))
        con.commit()
        count += 1
    await message.answer(f"➕ {html.escape(message.from_user.full_name)} присоединился. Игроков: {count}/{MAX_MAFIA_PLAYERS}")


@dp.message(Command("players"))
async def mafia_players_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        return
    with closing(db()) as con:
        rows = con.execute("SELECT user_id,name,alive FROM local_mafia_players WHERE chat_id=? ORDER BY rowid", (message.chat.id,)).fetchall()
    if not rows:
        await message.answer("Сейчас нет комнаты Мафии. Создай её командой /mafia.")
        return
    lines = [f"{html.escape(r['name'])} — <code>{r['user_id']}</code> {'(выбыл)' if not r['alive'] else ''}" for r in rows]
    await message.answer("👥 <b>Игроки и их ID</b>\n" + "\n".join(lines), parse_mode="HTML")


@dp.message(Command("startmafia"))
async def start_mafia_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        return
    with closing(db()) as con:
        row = con.execute("SELECT state FROM chat_games WHERE chat_id=? AND game='mafia'", (message.chat.id,)).fetchone()
        if not row:
            await message.answer("Сначала создай комнату /mafia.")
            return
        state = json.loads(row["state"])
        if state.get("owner") != message.from_user.id:
            await message.answer("Начать игру может создатель комнаты.")
            return
        players = con.execute("SELECT user_id,name FROM local_mafia_players WHERE chat_id=?", (message.chat.id,)).fetchall()
        if len(players) < MIN_MAFIA_PLAYERS:
            await message.answer(f"Нужно минимум {MIN_MAFIA_PLAYERS} игроков. Сейчас: {len(players)}.")
            return
        ids = [int(p["user_id"]) for p in players]
        random.shuffle(ids)
        roles = {str(uid): "мирный" for uid in ids}
        roles[str(ids[0])] = "мафия"; roles[str(ids[1])] = "доктор"; roles[str(ids[2])] = "детектив"
        for uid in ids:
            con.execute("UPDATE local_mafia_players SET role=?,alive=1 WHERE chat_id=? AND user_id=?", (roles[str(uid)], message.chat.id, uid))
        state = {"phase": "night", "owner": message.from_user.id, "players": ids, "alive": ids[:], "round": 1, "votes": {}, "night": {}, "roles": roles}
        con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?", (json.dumps(state), time.time(), message.chat.id))
        con.commit()
    for uid in ids:
        try:
            await bot.send_message(uid, f"Твоя роль в Мафии: <b>{roles[str(uid)].upper()}</b>.\n" + ("Ночью используй /kill ID, /heal ID или /check ID в личке бота." if roles[str(uid)] in ("мафия", "доктор", "детектив") else "Жди наступления дня."), parse_mode="HTML")
        except Exception:
            pass
    await message.answer("🌙 <b>Игра началась!</b> Роли отправлены в личные сообщения.\nНочью специальные роли выполняют действия в личке бота. Днём голосуйте командой /vote ID в группе.", parse_mode="HTML")


@dp.message(Command("stopgame"))
async def stop_game_cmd(message: Message):
    if not message.chat or message.chat.type == "private":
        return
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute("SELECT game,state FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if not row:
            await message.answer("В этом чате сейчас нет активной игры.")
            return
        state = json.loads(row["state"])
        owner = state.get("owner")
        if owner is not None and owner != message.from_user.id:
            await message.answer("Остановить игру может только её создатель.")
            return
        if owner is None:
            # Older games without an owner can only be stopped by a chat administrator.
            try:
                member = await bot.get_chat_member(message.chat.id, message.from_user.id)
                if member.status not in ("creator", "administrator"):
                    await message.answer("У этой старой игры нет сохранённого владельца. Остановить её может только администратор чата.")
                    return
            except Exception:
                await message.answer("Не удалось проверить права. Остановить эту старую игру может администратор чата.")
                return
        con.execute("DELETE FROM chat_games WHERE chat_id=?", (message.chat.id,))
        con.execute("DELETE FROM local_mafia_players WHERE chat_id=?", (message.chat.id,))
        con.commit()
    await message.answer("Игра остановлена.")


@dp.message(Command("kill"))
@dp.message(Command("heal"))
@dp.message(Command("check"))
async def local_mafia_night_action(message: Message):
    if not message.chat or message.chat.type != "private":
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Укажи ID цели, например /kill 123456789")
        return
    target = int(parts[1]); action = parts[0].split("@")[0].lstrip("/")
    with closing(db()) as con:
        rows = con.execute("SELECT g.chat_id,g.state,p.role,p.alive FROM chat_games g JOIN local_mafia_players p ON p.chat_id=g.chat_id WHERE g.game='mafia' AND p.user_id=?", (message.from_user.id,)).fetchall()
        if not rows:
            await message.answer("Активная локальная игра не найдена.")
            return
        row = rows[0]; state = json.loads(row["state"])
        if state.get("phase") != "night":
            await message.answer("Сейчас не ночь.")
            return
        role = row["role"]
        if not row["alive"]:
            await message.answer("Вы выбыли и не можете действовать.")
            return
        expected = {"kill": "мафия", "heal": "доктор", "check": "детектив"}.get(action)
        if role != expected:
            await message.answer("Твоя роль не может выполнить это действие.")
            return
        if target not in state["alive"] or target == message.from_user.id:
            await message.answer("Неверная цель: выбери живого другого игрока.")
            return
        state.setdefault("night", {})[action] = target
        announcement = None
        required = []
        for special_role, special_action in (("мафия", "kill"), ("доктор", "heal"), ("детектив", "check")):
            if any(state["roles"].get(str(uid)) == special_role for uid in state["alive"]):
                required.append(special_action)
        if all(k in state["night"] for k in required):
            victim = state["night"].get("kill")
            if victim != state["night"].get("heal") and victim in state["alive"]:
                state["alive"].remove(victim)
                con.execute("UPDATE local_mafia_players SET alive=0 WHERE chat_id=? AND user_id=?", (row["chat_id"], victim))
                announcement = f"🌅 Утром обнаружено, что игрок {victim} выбыл. Начинается обсуждение и голосование: /vote ID."
            else:
                announcement = "🌅 Все пережили ночь. Начинается обсуждение и голосование: /vote ID."
            state["phase"] = "day"
            state["votes"] = {}
            state["night"] = {}
            mafia_alive = sum(1 for x in state["alive"] if state["roles"].get(str(x)) == "мафия")
            town_alive = len(state["alive"]) - mafia_alive
            if mafia_alive == 0 or mafia_alive >= town_alive:
                state["phase"] = "finished"
                announcement += "\n🏁 Победили " + ("мирные жители!" if mafia_alive == 0 else "мафия!")
        con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?", (json.dumps(state), time.time(), row["chat_id"]))
        con.commit()
    await message.answer("Действие принято.")
    if announcement and bot:
        await bot.send_message(row["chat_id"], announcement)


@dp.message(Command("vote"))
async def local_mafia_vote(message: Message):
    if not message.chat or message.chat.type == "private":
        return
    parts = (message.text or "").split()
    if len(parts) < 2 or not parts[1].isdigit():
        await message.answer("Используй /vote ID игрока")
        return
    target = int(parts[1])
    with closing(db()) as con:
        row = con.execute("SELECT state FROM chat_games WHERE chat_id=? AND game='mafia'", (message.chat.id,)).fetchone()
        if not row:
            await message.answer("Активная Мафия не найдена.")
            return
        state = json.loads(row["state"])
        if state.get("phase") != "day":
            await message.answer("Сейчас не день голосования.")
            return
        if target not in state["players"]:
            await message.answer("Нет такого игрока в комнате.")
            return
        if message.from_user.id not in state.get("alive", state["players"]):
            await message.answer("Вы выбыли и не можете голосовать.")
            return
        if target not in state.get("alive", state["players"]):
            await message.answer("Этот игрок уже выбыл.")
            return
        if target == message.from_user.id:
            await message.answer("Нельзя голосовать за себя.")
            return
        state.setdefault("votes", {})[str(message.from_user.id)] = target
        announcement = None
        alive = state.get("alive", state["players"])
        if len(state["votes"]) >= len(alive):
            tally = {}
            for v in state["votes"].values(): tally[str(v)] = tally.get(str(v), 0) + 1
            if tally:
                high = max(tally.values()); leaders = [int(k) for k,v in tally.items() if v == high]
                if len(leaders) == 1 and leaders[0] in alive:
                    eliminated = leaders[0]; alive.remove(eliminated)
                    con.execute("UPDATE local_mafia_players SET alive=0 WHERE chat_id=? AND user_id=?", (message.chat.id, eliminated))
                    announcement = f"🗳️ Игрок {eliminated} исключён голосованием."
                else: announcement = "🗳️ Ничья голосов. Никто не исключён."
            mafia_alive = sum(1 for x in alive if state["roles"].get(str(x)) == "мафия")
            town_alive = len(alive) - mafia_alive
            if mafia_alive == 0 or mafia_alive >= town_alive:
                state["phase"] = "finished"
                announcement = (announcement or "") + "\n🏁 Победили " + ("мирные жители!" if mafia_alive == 0 else "мафия!")
            else:
                state["phase"] = "night"; state["round"] += 1; state["votes"] = {}
                announcement = (announcement or "") + "\n🌙 Наступила ночь. Спецроли, используйте /kill ID, /heal ID или /check ID в личке."
        con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?", (json.dumps(state), time.time(), message.chat.id))
        con.commit()
    await message.answer("Голос принят.")
    if announcement and bot:
        await bot.send_message(message.chat.id, announcement)


@dp.message(F.chat.type.in_({"group", "supergroup"}), ~F.text.startswith("/"))
async def local_words_messages(message: Message):
    if not message.text or not message.from_user:
        return
    ensure_user(message.from_user.id, message.from_user.full_name, message.from_user.username or "")
    reply = None
    with closing(db()) as con:
        con.execute("BEGIN IMMEDIATE")
        local = con.execute("SELECT game,state FROM chat_games WHERE chat_id=?", (message.chat.id,)).fetchone()
        if not local:
            con.rollback()
            return
        state = json.loads(local["state"])
        if local["game"] == "capitals":
            accepted, reply = apply_chat_capitals_state(state, message.from_user.id, message.text.strip(), message.from_user.first_name)
            if not accepted:
                con.rollback()
                return
            if state["round"] > len(CAPITALS):
                con.execute("DELETE FROM chat_games WHERE chat_id=?", (message.chat.id,))
            else:
                con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?",
                            (json.dumps(state, ensure_ascii=False), time.time(), message.chat.id))
        elif local["game"] == "words":
            error = apply_chat_word_state(state, message.from_user.id, message.text.strip(), message.from_user.full_name)
            if error:
                con.rollback()
                await message.reply(error)
                return
            reply = f"✅ {html.escape(message.from_user.first_name)}: <b>{html.escape(state['word'].upper())}</b>\nСледующая буква: <b>{next_letter(state['word'])}</b>."
            con.execute("UPDATE chat_games SET state=?,updated_at=? WHERE chat_id=?",
                        (json.dumps(state, ensure_ascii=False), time.time(), message.chat.id))
        else:
            con.rollback()
            return
        if state.get("scores"):
            names = {str(item.get("user")): item.get("name", "Игрок") for item in state.get("history", [])}
            ranking = sorted(state["scores"].items(), key=lambda item: item[1], reverse=True)[:5]
            score_text = " · ".join(f"{html.escape(names.get(uid, 'Игрок'))}: {score}" for uid, score in ranking)
            reply += f"\n🏆 Счёт: {score_text}"
        con.commit()
    await message.reply(reply, parse_mode="HTML")



# ----------------------------- Entrypoint ----------------------------------
async def run_all():
    global bot
    if not BOT_TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN в переменных окружения")
    init_db()
    bot = Bot(BOT_TOKEN)
    config = uvicorn.Config(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")), log_level="info", proxy_headers=True)
    server = uvicorn.Server(config)
    await asyncio.gather(server.serve(), dp.start_polling(bot))


if __name__ == "__main__":
    init_db()
    if not BOT_TOKEN:
        print("Укажите BOT_TOKEN в переменных окружения. Для локальной проверки интерфейса: DEV_MODE=true uvicorn main:app --port 8000")
        if DEV_MODE:
            uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "8000")))
        else:
            raise SystemExit(1)
    else:
        asyncio.run(run_all())