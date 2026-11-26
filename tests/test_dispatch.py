"""Тесты ядра рассылки: кто получает, кому досылается, как работают пауза и замок.

Запуск из корня проекта:
    python -m unittest discover -s tests -v

Сеть и рабочая база не используются: база временная, отправка подменена.
"""
import asyncio
import os
import tempfile
import time
import unittest
from unittest.mock import patch

from maxbot import people, storage


class FakeSender:
    """Подмена send_text/send_image: запоминает адресатов, часть из них «роняет»."""

    def __init__(self, fail_ids=()):
        self.fail_ids = set(fail_ids)
        self.sent: list[int] = []
        self.gate: asyncio.Event | None = None

    async def send_text(self, client, uid, text, **kw):
        if self.gate is not None:
            await self.gate.wait()
        if uid in self.fail_ids:
            return "failed"
        self.sent.append(uid)
        return "ok"

    async def send_image(self, client, uid, payload):
        return await self.send_text(client, uid, "")


async def fake_upload(client, path):
    return {"token": "x"}


class DispatchTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        storage.init_db(os.path.join(self.dir, "t.sqlite3"))
        # Озон: 1 и 3; WB: 2; обе организации: 4 (код 3).
        for uid, name, org in ((1, "Анна", 1), (2, "Борис", 2), (3, "Вера", 1), (4, "Глеб", 3)):
            storage.db("INSERT INTO recipients (user_id, name, active, org) VALUES (?, ?, 1, ?)",
                       (uid, name, org))
        self.aid = storage.archive_add(time.time(), "Заголовок", "Тело", "x.png", "успех", org=1)
        self.sender = FakeSender()
        patches = (
            patch.object(people, "send_text", self.sender.send_text),
            patch.object(people, "send_image", self.sender.send_image),
            patch.object(people, "upload_image", fake_upload),
        )
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def run_dispatch(self, kind="text", aid=None):
        return asyncio.run(people.dispatch_archive(None, aid or self.aid, kind))

    def test_sends_only_to_matching_organization(self):
        result = self.run_dispatch()
        self.assertEqual(result["state"], "done")
        self.assertEqual(sorted(self.sender.sent), [1, 3, 4])   # Борис (WB) не получает
        self.assertEqual((result["ok"], result["total"]), (3, 3))

    def test_second_press_does_not_duplicate(self):
        self.run_dispatch()
        self.sender.sent.clear()
        result = self.run_dispatch()
        self.assertEqual(result["state"], "completed")
        self.assertEqual(self.sender.sent, [])

    def test_retry_resends_only_failed(self):
        self.sender.fail_ids = {3}
        first = self.run_dispatch()
        self.assertEqual(first["failed"], ["Вера"])
        self.sender.fail_ids = set()
        self.sender.sent.clear()
        second = self.run_dispatch()
        self.assertEqual(self.sender.sent, [3])
        self.assertEqual(second["failed"], [])
        self.assertEqual((second["ok"], second["total"]), (3, 3))

    def test_format_is_locked_after_first_choice(self):
        self.run_dispatch("text")
        result = self.run_dispatch("image")
        self.assertEqual(result["state"], "wrong_kind")
        self.assertEqual(result["kind"], "text")

    def test_paused_recipient_is_skipped_and_counted(self):
        storage.db("UPDATE recipients SET active = 0 WHERE user_id = 3")
        result = self.run_dispatch()
        self.assertEqual(sorted(self.sender.sent), [1, 4])
        self.assertEqual(result["paused"], 1)
        self.assertEqual((result["ok"], result["total"]), (2, 2))

    def test_resumed_recipient_gets_material_on_next_press(self):
        storage.db("UPDATE recipients SET active = 0 WHERE user_id = 3")
        self.run_dispatch()
        storage.db("UPDATE recipients SET active = 1 WHERE user_id = 3")
        self.sender.sent.clear()
        self.run_dispatch()
        self.assertEqual(self.sender.sent, [3])

    def test_all_paused_means_no_recipients(self):
        storage.db("UPDATE recipients SET active = 0")
        result = self.run_dispatch()
        self.assertEqual(result["state"], "no_recipients")
        self.assertEqual(self.sender.sent, [])

    def test_failed_recognition_is_not_dispatched(self):
        bad = storage.archive_add(time.time(), "Ошибка", "", "x.png", "ошибка", org=1)
        self.assertEqual(self.run_dispatch(aid=bad)["state"], "no_result")

    def test_missing_archive(self):
        self.assertEqual(self.run_dispatch(aid=999)["state"], "missing")

    def test_parallel_dispatch_is_blocked_by_lock(self):
        async def scenario():
            self.sender.gate = asyncio.Event()
            first = asyncio.create_task(people.dispatch_archive(None, self.aid, "text"))
            await asyncio.sleep(0.05)                    # первая задача держит замок
            second = await people.dispatch_archive(None, self.aid, "text")
            self.sender.gate.set()
            return second, await first
        second, first = asyncio.run(scenario())
        self.assertEqual(second["state"], "busy")
        self.assertEqual(first["state"], "done")
        self.assertEqual(sorted(self.sender.sent), [1, 3, 4])   # каждому ровно один раз

    def test_image_upload_failure_sends_nothing(self):
        async def broken(client, path):
            raise OSError("нет файла")
        with patch.object(people, "upload_image", broken):
            result = self.run_dispatch("image")
        self.assertEqual(result["state"], "upload_failed")
        self.assertEqual(self.sender.sent, [])


class RecipientRequestTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        storage.init_db(os.path.join(self.dir, "t.sqlite3"))
        storage.db("INSERT INTO recipients (user_id, name, active, org) VALUES (1, 'Анна', 1, 3)")
        self.messages: list[str] = []

        async def fake_send(client, uid, text, **kw):
            self.messages.append(text)
            return "ok"
        p = patch.object(people, "send_text", fake_send)
        p.start()
        self.addCleanup(p.stop)
        for i, (title, body) in enumerate((("Склад", "про склад"), ("Касса", "про кассу"))):
            aid = storage.archive_add(time.time() + i, title, body, "x", "успех", org=3)
            storage.record_delivery(aid, 1, "ok")

    def ask(self, text):
        asyncio.run(people.handle_recipient_request(None, 1, text))

    def test_repeat_last(self):
        self.ask("повтори")
        self.assertEqual(len(self.messages), 1)
        self.assertIn("Касса", self.messages[0])

    def test_repeat_by_topic(self):
        self.ask("повтори по теме склад")
        self.assertEqual(len(self.messages), 1)
        self.assertIn("Склад", self.messages[0])

    def test_removed_forms_show_help(self):
        for text in ("повтори 1", "повтори за 01.01.2026"):
            self.messages.clear()
            self.ask(text)
            self.assertIn("Доступно", self.messages[0])


if __name__ == "__main__":
    unittest.main()
