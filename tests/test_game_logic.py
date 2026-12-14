import json
import os
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from unittest.mock import patch

os.environ["DEV_MODE"] = "true"
os.environ.setdefault("BOT_TOKEN", "test-token")

import main


class GameHubLogicTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        main.DATABASE_PATH = os.path.join(self.temp_dir.name, "test.sqlite3")
        main.init_db()

    async def asyncTearDown(self):
        self.temp_dir.cleanup()


    def _signed_init_data(self, token="unit-test-token", user=None, auth_date=None, signature=None):
        from urllib.parse import urlencode
        import hashlib
        import hmac
        params = {
            "auth_date": str(int(auth_date if auth_date is not None else time.time())),
            "query_id": "AAExample",
            "user": json.dumps(user or {"id": 812345, "first_name": "Тест"}, ensure_ascii=False, separators=(",", ":")),
        }
        if signature is not None:
            params["signature"] = signature
        check = "\n".join(f"{key}={value}" for key, value in sorted(params.items()))
        secret = hmac.new(b"WebAppData", token.encode("utf-8"), hashlib.sha256).digest()
        params["hash"] = hmac.new(secret, check.encode("utf-8"), hashlib.sha256).hexdigest()
        return urlencode(params)

    def test_telegram_init_data_matches_telegram_documentation_vector(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = "5768337691:AAH5YkoiEuPk8-FZa32hStHTqXiLPtAEhx8"
            sample = (
                "query_id=AAHdF6IQAAAAAN0XohDhrOrc"
                "&user=%7B%22id%22%3A279058397%2C%22first_name%22%3A%22Vladislav%22"
                "%2C%22last_name%22%3A%22Kibenko%22%2C%22username%22%3A%22vdkfrost%22"
                "%2C%22language_code%22%3A%22ru%22%2C%22is_premium%22%3Atrue%7D"
                "&auth_date=1662771648"
                "&hash=c501b71e775f74ce10e377dea85a7ea24ecd640b223ea86dfe453e0eaed2e2b2"
            )
            with patch("main.time.time", return_value=1662771708):
                user = main.verify_init_data(sample)
            self.assertEqual(user["id"], 279058397)
        finally:
            main.BOT_TOKEN = old_token

    def test_telegram_init_data_accepts_valid_signature(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = "unit-test-token"
            result = main.verify_init_data(self._signed_init_data())
            self.assertEqual(result["id"], 812345)
        finally:
            main.BOT_TOKEN = old_token

    def test_telegram_init_data_includes_optional_signature_in_bot_hmac(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = "unit-test-token"
            signed = self._signed_init_data(signature="optional-signature")
            result = main.verify_init_data(signed)
            self.assertEqual(result["id"], 812345)

            tampered = signed.replace("optional-signature", "changed-signature")
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(tampered)
            self.assertIn("bad_hash", error.exception.detail)
        finally:
            main.BOT_TOKEN = old_token

    def test_database_migrates_legacy_user_rating_columns(self):
        legacy_path = os.path.join(self.temp_dir.name, "legacy.sqlite3")
        with closing(sqlite3.connect(legacy_path)) as con:
            con.execute("""CREATE TABLE users (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL, username TEXT DEFAULT '',
                xp INTEGER NOT NULL DEFAULT 0, words_rating INTEGER NOT NULL DEFAULT 1000,
                wins INTEGER NOT NULL DEFAULT 0, losses INTEGER NOT NULL DEFAULT 0,
                created_at REAL NOT NULL
            )""")
            con.commit()
        old_path = main.DATABASE_PATH
        try:
            main.DATABASE_PATH = legacy_path
            main.init_db()
            with closing(main.db()) as con:
                columns = {row["name"] for row in con.execute("PRAGMA table_info(users)")}
            self.assertIn("capitals_rating", columns)
            self.assertIn("mafia_rating", columns)
            with closing(main.db()) as con:
                self.assertIsNotNone(con.execute(
                    "SELECT name FROM sqlite_master WHERE type='index' AND name='idx_match_players_user'"
                ).fetchone())
        finally:
            main.DATABASE_PATH = old_path

    def test_health_checks_database_connectivity(self):
        result = main.health()
        self.assertTrue(result["ok"])
        self.assertEqual(result["database"], "ok")

    def test_telegram_init_data_rejects_tampering_and_wrong_token(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = "unit-test-token"
            signed = self._signed_init_data()
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(signed.replace("AAExample", "Changed"))
            self.assertEqual(error.exception.status_code, 401)
            self.assertIn("bad_hash", error.exception.detail)

            main.BOT_TOKEN = "different-token"
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(signed)
            self.assertIn("bad_hash", error.exception.detail)
        finally:
            main.BOT_TOKEN = old_token

    def test_telegram_init_data_rejects_expired_and_duplicate_fields(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = "unit-test-token"
            expired = self._signed_init_data(auth_date=time.time() - 86401)
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(expired)
            self.assertIn("expired_or_future_auth_date", error.exception.detail)

            signed = self._signed_init_data()
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(signed + "&auth_date=1")
            self.assertIn("duplicate_fields", error.exception.detail)
        finally:
            main.BOT_TOKEN = old_token

    def test_telegram_init_data_requires_configured_bot_token(self):
        old_token = main.BOT_TOKEN
        try:
            main.BOT_TOKEN = ""
            with self.assertRaises(main.HTTPException) as error:
                main.verify_init_data(self._signed_init_data())
            self.assertEqual(error.exception.status_code, 503)
        finally:
            main.BOT_TOKEN = old_token

    async def test_demo_auth_is_only_available_on_localhost(self):
        old_mode, old_url = main.DEV_MODE, main.PUBLIC_URL
        try:
            main.DEV_MODE = True
            main.PUBLIC_URL = "https://public.example"
            with self.assertRaises(main.HTTPException) as error:
                await main.current_user(None, "900000001")
            self.assertEqual(error.exception.status_code, 401)

            main.PUBLIC_URL = "http://localhost.attacker.example"
            self.assertFalse(main.local_demo_enabled())
            with self.assertRaises(main.HTTPException):
                await main.current_user(None, "900000001")

            main.PUBLIC_URL = "http://localhost:8000"
            user = await main.current_user(None, "900000001")
            self.assertEqual(user["id"], 900000001)
        finally:
            main.DEV_MODE, main.PUBLIC_URL = old_mode, old_url

    def test_mini_app_buttons_and_element_references_resolve(self):
        import re
        functions = set(re.findall(r'(?:async\s+)?function\s+([A-Za-z_$][\w$]*)\s*\(', main.HTML))
        handlers = set(re.findall(r'onclick="([A-Za-z_$][\w$]*)\s*\(', main.HTML))
        self.assertFalse(handlers - functions, f"Undefined click handlers: {handlers - functions}")
        ids = set(re.findall(r'\bid="([^"]+)"', main.HTML))
        lookups = set(re.findall(r'getElementById\([\'"]([^\'"]+)[\'"]\)', main.HTML))
        self.assertFalse(lookups - ids, f"Missing HTML element IDs: {lookups - ids}")

    def test_api_routes_use_explicit_telegram_auth_header(self):
        schema = main.app.openapi()
        protected = [path for path in schema["paths"] if path.startswith("/api/")]
        self.assertTrue(protected)
        for path in protected:
            for operation in schema["paths"][path].values():
                if not isinstance(operation, dict) or "parameters" not in operation:
                    continue
                headers = {item["name"].lower() for item in operation["parameters"] if item.get("in") == "header"}
                self.assertIn("x-telegram-init-data", headers, path)

    def test_embedded_mini_app_javascript_compiles(self):
        import re
        import shutil
        import subprocess
        if not shutil.which("node"):
            self.skipTest("Node.js is not installed")
        match = re.search(r"<script>\s*(.*?)\s*</script>", main.HTML, re.S)
        self.assertIsNotNone(match, "Inline Mini App script not found")
        with tempfile.NamedTemporaryFile("w", suffix=".js", encoding="utf-8") as script:
            script.write(match.group(1))
            script.flush()
            checked = subprocess.run(
                ["node", "--check", script.name],
                text=True, capture_output=True, timeout=15
            )
        self.assertEqual(checked.returncode, 0, checked.stderr)

    async def test_friend_room_requires_owner_to_cancel_and_starts_for_both(self):
        room = await main.api_room_create(main.RoomCreateRequest(game="words"), None, "501")
        code = room["code"]

        with self.assertRaises(main.HTTPException) as error:
            await main.api_room_cancel(code, None, "502")
        self.assertEqual(error.exception.status_code, 403)

        joined = await main.api_room_join(main.RoomJoinRequest(code=code), None, "502")
        self.assertEqual(joined["status"], "matched")
        self.assertEqual(joined["game"], "words")

        status = await main.api_room_status(code, None, "501")
        self.assertEqual(status["status"], "started")
        self.assertEqual(status["match_id"], joined["match_id"])

    async def test_public_word_game_state_rejects_verbs_repeats_and_consecutive_turns(self):
        state = {"word": "заказ", "used": ["заказ"], "scores": {}, "history": [], "round": 1, "last_user": None}
        self.assertIsNotNone(main.apply_chat_word_state(state, 701, "читать", "А"))
        self.assertIsNone(main.apply_chat_word_state(state, 701, "забор", "А"))
        self.assertIsNotNone(main.apply_chat_word_state(state, 701, "работа", "А"))
        self.assertIsNotNone(main.apply_chat_word_state(state, 702, "забор", "Б"))

    async def test_public_capitals_awards_first_correct_answer_and_changes_question(self):
        country = next(iter(main.CAPITALS))
        state = {"country": country, "used": [country], "scores": {}, "history": [], "round": 1}
        accepted, reply = main.apply_chat_capitals_state(state, 701, main.CAPITALS[country][0], "Игрок")
        self.assertTrue(accepted)
        self.assertEqual(state["scores"]["701"], 1)
        self.assertEqual(state["round"], 2)
        self.assertNotEqual(state["country"], country)
        self.assertIn("Следующая страна", reply)
        accepted, _ = main.apply_chat_capitals_state(state, 702, "неправильный ответ", "Другой")
        self.assertFalse(accepted)
        self.assertEqual(state["scores"].get("702", 0), 0)

    async def test_verbs_are_not_valid_but_nouns_are(self):
        for verb in ("читать", "бежать", "читаю", "говорит", "прыгали", "смеяться"):
            self.assertFalse(main.valid_word(verb), verb)
        for noun in ("книга", "машина", "собака", "работа", "замок"):
            self.assertTrue(main.valid_word(noun), noun)

if __name__ == "__main__":
    unittest.main()
