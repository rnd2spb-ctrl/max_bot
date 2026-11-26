"""Тесты ссылок-приглашений: отчёт простым текстом и подключение получателя.

Запуск из корня проекта:
    python -m unittest discover -s tests -v
"""
import asyncio
import os
import tempfile
import unittest
from unittest.mock import patch

from maxbot import base, people, storage


class InviteTests(unittest.TestCase):
    def setUp(self):
        storage.init_db(os.path.join(tempfile.mkdtemp(), "t.sqlite3"))
        self.messages: list[str] = []

        async def fake_send(client, uid, text, **kw):
            self.messages.append(text)
            return "ok"
        for p in (patch.object(people, "send_text", fake_send),
                  patch.object(base.CFG, "bot_name", "demo_bot")):
            p.start()
            self.addCleanup(p.stop)

    def test_links_report_is_plain_text(self):
        asyncio.run(people.send_links(None, 1, [("Анна", 1), ("Борис", 3)]))
        text = self.messages[0]
        self.assertIn("01 Анна — Озон", text)
        self.assertIn("02 Борис — Озон и WB", text)
        self.assertIn("https://max.ru/demo_bot?start=", text)
        self.assertNotIn("<", text)

    def test_duplicate_name_is_reported(self):
        asyncio.run(people.send_links(None, 1, [("Анна", 3)]))
        self.messages.clear()
        asyncio.run(people.send_links(None, 1, [("Анна", 3)]))
        self.assertIn("Не удалось создать ссылки", self.messages[0])

    def test_invite_flow_connects_recipient(self):
        token = people.create_invite("Анна", 2)
        asyncio.run(people.handle_invite_start(None, 55, token, "Анна"))
        self.assertIn("Вы — Анна", self.messages[-1])
        self.assertTrue(asyncio.run(people.handle_invite_reply(None, 55, "да")))
        self.assertEqual(storage.q("SELECT name, org FROM recipients WHERE user_id = 55"), [("Анна", 2)])

    def test_link_cannot_be_reused(self):
        token = people.create_invite("Анна", 3)
        asyncio.run(people.handle_invite_start(None, 55, token, "Анна"))
        asyncio.run(people.handle_invite_reply(None, 55, "да"))
        asyncio.run(people.handle_invite_start(None, 66, token, "Другой"))
        self.assertIn("недействительна", self.messages[-1])


if __name__ == "__main__":
    unittest.main()
