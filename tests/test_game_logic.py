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

    async def test_global_words_is_shared_and_rejects_repeats_and_self_turns(self):
        first = await main.api_global_words_join(None, "701")
        second = await main.api_global_words_join(None, "702")
        self.assertEqual(first["match_id"], second["match_id"])
        match_id = first["match_id"]

        with closing(main.db()) as con:
            row = con.execute("SELECT state FROM matches WHERE id=?", (match_id,)).fetchone()
            state = json.loads(row["state"])
        self.assertTrue(state["global_mode"])
        self.assertEqual(set(state["players"]), {701, 702})

        # Force a known chain start; duplicate words are rejected by the shared server state.
        with closing(main.db()) as con:
            row = con.execute("SELECT state FROM matches WHERE id=?", (match_id,)).fetchone()
            state = json.loads(row["state"])
            state["word"] = "заказ"
            state["used"] = ["заказ"]
            con.execute("UPDATE matches SET state=? WHERE id=?",
                        (json.dumps(state, ensure_ascii=False), match_id))
            con.commit()

        with self.assertRaises(main.HTTPException) as duplicate:
            await main.api_match_action(match_id, main.ActionRequest(action="word", value="заказ"), None, "702")
        self.assertEqual(duplicate.exception.status_code, 409)

        await main.api_match_action(match_id, main.ActionRequest(action="word", value="забор"), None, "701")
        with self.assertRaises(main.HTTPException) as same_player:
            await main.api_match_action(match_id, main.ActionRequest(action="word", value="работа"), None, "701")
        self.assertEqual(same_player.exception.status_code, 409)


    async def test_common_verbs_are_valid_words(self):
        self.assertTrue(main.valid_word("читать"))
        self.assertTrue(main.valid_word("бежать"))


if __name__ == "__main__":
    unittest.main()
