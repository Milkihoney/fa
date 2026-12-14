import json
import os
import tempfile
import time
import unittest
from contextlib import closing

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
