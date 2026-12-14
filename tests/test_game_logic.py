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

    async def test_solo_words_allows_repeated_word_and_bot_replies(self):
        started = await main.api_solo_start(main.QueueRequest(game="words", difficulty="medium"), None, "601")
        match_id = started["match_id"]

        with closing(main.db()) as con:
            row = con.execute("SELECT state FROM matches WHERE id=?", (match_id,)).fetchone()
            state = json.loads(row["state"])
            # "заказ" ends in З, so it is a valid continuation of itself.
            state["word"] = "заказ"
            state["used"] = ["заказ"]
            state["round"] = 1
            state["turn"] = 0
            state["deadline"] = time.time() + main.TURN_SECONDS
            con.execute("UPDATE matches SET state=? WHERE id=?",
                        (json.dumps(state, ensure_ascii=False), match_id))
            con.commit()

        await main.api_match_action(
            match_id,
            main.ActionRequest(action="word", value="заказ"),
            None,
            "601",
        )

        with main.db() as con:
            row = con.execute("SELECT state FROM matches WHERE id=?", (match_id,)).fetchone()
            state = json.loads(row["state"])

        self.assertEqual(state["history"][0]["word"], "заказ")
        self.assertEqual(state["history"][1]["user"], -1)
        self.assertEqual(state["turn"], 0)
        self.assertEqual(state["round"], 3)

    async def test_common_verbs_are_valid_words(self):
        self.assertTrue(main.valid_word("читать"))
        self.assertTrue(main.valid_word("бежать"))


if __name__ == "__main__":
    unittest.main()
