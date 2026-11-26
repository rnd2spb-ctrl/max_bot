"""Команды владельца, мастер настройки, обработка картинок по очереди."""
from __future__ import annotations

import asyncio
import json
import re
import time
from typing import Optional
import httpx
from . import base
from .ai import AIError, ai_error_text, recognize
from .base import MSG, ORG_LABELS, compose_text, fmt_ts, log, redact, split_title_body
from .max_api import ImageError, download_image
from .people import (
    delivery_summary, dispatch_archive, find_recipient,
    invite_view, parse_names, parse_names_with_org, send_links,
)
from .storage import (
    archive_add, archive_rows, db, del_setting, filter_rows, get_prompt, get_setting,
    image_hash, image_known, image_store, purge_archive, q, recipients_for_org, set_setting,
)
from .transport import answer_callback, send_message, send_text


HELP = """/recipients — список получателей
/add [имя] [код] — создать ссылки (одно или несколько имён, каждое с новой строки)
/links — статусы ссылок
/newlink [имя] [код] — перевыпустить ссылки (одно или несколько имён, каждое с новой строки)
Код после имени: 1 — Озон, 2 — WB, 3 — обе организации (по умолчанию).
/revoke [имя] — отозвать неиспользованную ссылку; несколько имён — каждое с новой строки
/remove [имя или ID] — удалить подключённого получателя; несколько имён/ID — каждое с новой строки
/pause [имя или ID] — временно не слать получателю
/resume [имя или ID] — снова слать получателю
/archive [N] — последние N записей (по умолчанию 10)
/archive find [слово или дата] — поиск в архиве
/prompt — показать промпт
/prompt set [текст] — заменить промпт
/prompt reset — вернуть стандартный промпт
/status — состояние
/help — этот список"""


async def handle_owner_command(client: httpx.AsyncClient, owner_id: int, text: str) -> None:
    parts = text.strip().split(None, 1)              # перенос строки тоже разделяет команду и аргумент
    cmd = parts[0].lower() if parts else ""
    arg = parts[1].strip() if len(parts) > 1 else ""
    log.info("команда владельца: %s", cmd)

    async def reply(s: str) -> None:
        await send_text(client, owner_id, s)

    if cmd == "/help":
        await reply(HELP)
    elif cmd == "/recipients":
        rows = q("SELECT user_id, name, active, org FROM recipients ORDER BY name")
        labels = ORG_LABELS
        await reply("\n".join(
            f"{n} — {u} — {'активен' if a else 'отключён'} — {labels.get(o, o)}"
            for u, n, a, o in rows
        ) or "Получателей нет.")
    elif cmd == "/add":
        names = parse_names_with_org(arg)
        if not names:
            await reply("Формат: /add Имя [код]. Код после имени: 1 — Озон, 2 — WB, 3 — обе.")
        else:
            await send_links(client, owner_id, names)
    elif cmd == "/links":
        rows = q("SELECT name, status, expires_ts, user_id FROM invites ORDER BY id DESC LIMIT 50")
        await reply("\n".join(f"{n} — {invite_view(s, e, u)}" for n, s, e, u in rows)
                    or "Ссылок ещё не создавали. Создать: /add Имя.")
    elif cmd == "/newlink":
        names = parse_names_with_org(arg)
        if not names:
            await reply("Формат: /newlink Имя [код]. Несколько имён — каждое с новой строки.")
        else:
            for name, _org in names:
                n = db("UPDATE invites SET status = 'отозвана' WHERE lower(name) = lower(?) "
                       "AND status IN ('ожидает', 'ждёт подтверждения')", (name,)).rowcount
                if n:
                    log.info("перевыпуск ссылки: %s, отозвано старых: %s", name, n)
            await send_links(client, owner_id, names)
    elif cmd == "/revoke":
        names = list(dict.fromkeys(parse_names(arg)))
        if not names:
            await reply("Формат: /revoke Имя. Несколько имён — каждое с новой строки.")
            return

        results = []
        for name in names:
            n = db(
                "UPDATE invites SET status = 'отозвана' WHERE lower(name) = lower(?) "
                "AND status IN ('ожидает', 'ждёт подтверждения')",
                (name,),
            ).rowcount
            if n:
                results.append(f"«{name}»: отозвано ссылок: {n}.")
                continue

            rec = find_recipient(name)
            if rec:
                results.append(
                    f"«{rec[1]}»: уже подключён (ID {rec[0]}); для удаления используйте /remove."
                )
            else:
                results.append(f"«{name}»: активная ссылка не найдена.")

        await reply("\n".join(results))
    elif cmd == "/remove":
        names = list(dict.fromkeys(parse_names(arg)))
        if not names:
            await reply("Формат: /remove Имя или ID. Несколько имён/ID — каждое с новой строки.")
            return

        targets = []
        seen_ids = set()
        pending_invites = []
        missing = []
        for name in names:
            rec = find_recipient(name)
            if rec:
                if rec[0] not in seen_ids:
                    targets.append(rec)
                    seen_ids.add(rec[0])
            elif q(
                "SELECT 1 FROM invites WHERE lower(name) = lower(?) "
                "AND status IN ('ожидает', 'ждёт подтверждения') LIMIT 1",
                (name,),
            ):
                pending_invites.append(name)
            else:
                missing.append(name)

        if not targets:
            messages = []
            if pending_invites:
                messages.append(
                    "Ещё не подключились (для отзыва приглашений используйте /revoke): "
                    + ", ".join(pending_invites) + "."
                )
            if missing:
                messages.append("Не найдены: " + ", ".join(missing) + ".")
            await reply("\n".join(messages) or "Подключённые получатели не найдены.")
            return

        set_setting("pending", json.dumps({
            "type": "remove",
            "targets": [list(rec) for rec in targets],
        }))
        message = "Удалить получателей: " + ", ".join(rec[1] for rec in targets) + "? Ответьте «да»."
        if pending_invites:
            message += (
                "\nЕщё не подключились (для отзыва приглашений используйте /revoke): "
                + ", ".join(pending_invites) + "."
            )
        if missing:
            message += "\nНе найдены: " + ", ".join(missing) + "."
        await reply(message)
    elif cmd == "/archive":
        rows = archive_rows()
        if arg.lower().startswith("find"):
            rows = filter_rows(rows, arg[4:])
        else:
            rows = rows[: int(arg) if arg.isdigit() else 10]
        await reply("\n".join(f"{r[0]}. {fmt_ts(r[1])} — {r[2]} [{r[4]}]" for r in rows) or "Записей нет.")
    elif cmd in ("/pause", "/resume"):
        rec = find_recipient(arg)
        if not rec:
            await reply("Получатель не найден.")
        else:
            active = 1 if cmd == "/resume" else 0
            db("UPDATE recipients SET active = ? WHERE user_id = ?", (active, rec[0]))
            await reply(f"{rec[1]}: {'включён' if active else 'отключён, рассылки не получает'}.")
    elif cmd == "/prompt":
        if arg.lower() == "reset":
            del_setting("prompt")
            await reply("Промпт сброшен на стандартный:\n\n" + get_prompt())
        elif arg.lower().startswith("set"):
            new = arg[3:].strip()
            if not new:
                await reply("Формат: /prompt set [новый текст]")
                return
            set_setting("pending", json.dumps({"type": "set_prompt", "text": new}))
            await reply(f"Старый промпт:\n{get_prompt()}\n\nНовый промпт:\n{new}\n\n"
                        "Заменить? Ответьте «да». Новый промпт применится к следующим изображениям.")
        else:
            await reply(get_prompt())
    elif cmd == "/status":
        n_rec = q("SELECT COUNT(*) FROM recipients")[0][0]
        n_arc = q("SELECT COUNT(*) FROM archive")[0][0]
        last = q("SELECT id, ts, title, status FROM archive ORDER BY id DESC LIMIT 1")
        last_s = f"{last[0][0]}. {fmt_ts(last[0][1])} — {last[0][2]} [{last[0][3]}]" if last else "нет"
        lines = [f"Получателей: {n_rec}", f"Записей в архиве: {n_arc}", f"Последний результат: {last_s}",
                 f"Модель: {base.CFG.openrouter_model}"]
        await reply("\n".join(lines))
    else:
        await reply("Неизвестная команда. /help — список команд.")


async def execute_pending(client: httpx.AsyncClient, owner_id: int, p: dict) -> None:
    if p["type"] == "remove":
        targets = p.get("targets")
        if targets is None:  # совместимость с ранее сохранённым одиночным подтверждением
            user_id = p["user_id"]
            rows = q("SELECT name FROM recipients WHERE user_id = ?", (user_id,))
            name = rows[0][0] if rows else str(user_id)
            targets = [[user_id, name]]

        removed = []
        for user_id, name in targets:
            deleted = db("DELETE FROM recipients WHERE user_id = ?", (user_id,)).rowcount
            if deleted:
                removed.append(name)

        if removed:
            if len(removed) == 1:
                result_text = f"Получатель «{removed[0]}» удалён."
            else:
                result_text = "Получатели удалены: " + ", ".join(removed) + "."
        else:
            result_text = "Выбранные получатели уже отсутствуют."
        await send_text(client, owner_id, result_text)
    elif p["type"] == "set_prompt":
        set_setting("prompt", p["text"])
        await send_text(client, owner_id, "Промпт заменён.")
def dispatch_result_text(result: dict) -> str:
    """Понятный итог рассылки для владельца."""
    state = result.get("state")
    kind = result.get("kind")
    kind_text = "текст" if kind == "text" else "картинка" if kind == "image" else "материал"
    if state == "busy":
        return "Рассылка этого материала уже выполняется. Дождитесь её завершения."
    if state == "wrong_kind":
        chosen = "текст" if kind == "text" else "картинка"
        return f"Формат уже выбран: {chosen}. Для этого материала другой формат выбрать нельзя."
    if state == "missing":
        return "Запись архива не найдена (возможно, уже удалена по сроку хранения)."
    if state == "no_result":
        return "Для этой записи рассылка недоступна: распознавание завершилось ошибкой."
    if state == "no_recipients":
        if int(result.get("paused", 0)):
            return ("Все получатели этой организации на паузе. "
                    "Включите нужных командой /resume и нажмите кнопку ещё раз.")
        return MSG["no_recipients"]
    if state == "upload_failed":
        return ("Не удалось загрузить изображение в MAX. Получателям ничего не отправлено. "
                "Нажмите ту же кнопку ещё раз.")
    suffix = delivery_summary(int(result.get("ok", 0)), int(result.get("total", 0)),
                              result.get("failed", []), paused=int(result.get("paused", 0)))
    if state == "completed":
        return f"Все получатели уже получили этот материал. {suffix}"
    return f"Рассылка ({kind_text}). {suffix}"


def parse_org_directive(text: str) -> tuple[int, bool]:
    t = (text or "").strip().lower()
    mapping = {"1": 1, "2": 2, "3": 3, "озон": 1, "wb": 2, "вб": 2, "все": 3}
    if not t:
        return 3, True
    if t in mapping:
        return mapping[t], True
    return 3, False


async def process_images(client: httpx.AsyncClient, uid: int, m: dict) -> None:
    directive_text = m.get("text", "")
    target_org, recognized = parse_org_directive(directive_text)
    if directive_text.strip() and not recognized:
        await send_text(
            client, uid,
            f"Подпись «{directive_text.strip()}» не распознана как код организации, "
            "используется «обе» по умолчанию.",
        )
    purge_archive()
    base.CFG.save_dir.mkdir(parents=True, exist_ok=True)
    received_at = time.time()
    mid_part = re.sub(r"[^A-Za-z0-9_-]", "_", str(m["mid"]))[:16]     # имя файла без опасных символов
    for i, p in enumerate(m["images"]):
        try:
            data, fmt = await download_image(client, p["url"])
        except ImageError as e:                      # формат или размер
            await send_text(client, uid, str(e))
            continue
        except RuntimeError:
            log.exception("скачивание mid=%s", m["mid"])
            await send_text(client, uid, MSG["no_file"])
            continue
        digest = image_hash(data)
        if image_known(digest):                      # та же картинка уже обрабатывалась: нейросеть не вызываем
            log.info("картинка mid=%s уже обрабатывалась (хеш %s…)", m["mid"], digest[:12])
            await send_text(client, uid, MSG["already_done"])
            continue
        path = base.CFG.save_dir / f"{int(received_at)}_{mid_part}_{i}.{fmt}"
        path.write_bytes(data)
        log.info("картинка mid=%s принята: %s, %d байт, отправляю в нейросеть", m["mid"], fmt, len(data))
        try:
            result = await recognize(client, data, fmt)
        except (AIError, httpx.HTTPError, KeyError, IndexError, ValueError) as e:
            log.error("распознавание mid=%s не удалось: %s", m["mid"], redact(str(e)))
            archive_add(received_at, "Ошибка распознавания", "", str(path), "ошибка", org=target_org)
            await send_text(client, uid, ai_error_text(e))
            continue
        # заголовок записи архива — первая непустая строка ответа, тело — всё остальное
        title, body = split_title_body(result)
        aid = archive_add(received_at, title, body, str(path), "успех", org=target_org)
        image_store(digest, received_at, aid)
        log.info("распознано: запись архива №%d, заголовок «%s», тело %d знаков", aid, title[:60], len(body))
        org_label = ORG_LABELS[target_org]
        if not recipients_for_org(target_org):
            await send_text(client, uid, f"Нет активных получателей для организации «{org_label}».")
            continue
        await send_text(client, uid, compose_text(title, body))
        buttons = [[
            {"type": "callback", "text": "Текст", "payload": f"deliver:text:{aid}"},
            {"type": "callback", "text": "Картинка", "payload": f"deliver:image:{aid}"},
        ]]
        await send_message(
            client, uid,
            f"Что разослать получателям ({org_label}) — распознанный текст или саму картинку?",
            attachments=[{"type": "inline_keyboard", "payload": {"buttons": buttons}}],
        )


_user_locks: dict[int, asyncio.Lock] = {}


async def handle_owner(client: httpx.AsyncClient, uid: int, m: dict) -> None:
    """Порядок: подтверждение «да» -> команды «/» -> изображения -> «Нужно прислать изображение»."""
    text = m["text"]
    lock = _user_locks.setdefault(uid, asyncio.Lock())
    async with lock:                                 # тексты и настройка идут строго по очереди
        pending = get_setting("pending")
        if pending:                                  # подтверждение ожидающего действия
            del_setting("pending")
            if text.lower() == "да":
                await execute_pending(client, uid, json.loads(pending))
                return
            await send_text(client, uid, MSG["cancelled"])   # любой другой ответ отменяет действие
        if text.startswith("/"):                     # команды (даже если приложена картинка)
            await handle_owner_command(client, uid, text)
            return
        if not m["images"]:                          # текст без «/» и без картинки
            await send_text(client, uid, MSG["need_image"])
            return
    await process_images(client, uid, m)             # изображения (вне замка: ИИ долго, команды не ждут)


# ---------- нажатие inline-кнопки («Текст» / «Картинка» после распознавания) ----------
async def handle_callback(client: httpx.AsyncClient, update: dict) -> None:
    """Обрабатывает выбор формата; формат закрепляется за записью навсегда.

    Пока есть недоставленные получатели, остаётся кнопка выбранного формата:
    повторное нажатие досылает только им.
    """
    cb = update.get("callback") if isinstance(update.get("callback"), dict) else update
    callback_id = cb.get("callback_id") or update.get("callback_id")
    payload = cb.get("payload") if cb.get("payload") is not None else update.get("payload")
    user = cb.get("user") if isinstance(cb.get("user"), dict) else (update.get("user") or {})
    uid = user.get("user_id")

    async def ans(
        text: Optional[str] = None,
        attachments: Optional[list[dict]] = None,
        remove_attachments: bool = True,
    ) -> None:
        if callback_id:
            await answer_callback(
                client, callback_id, text,
                attachments=attachments,
                remove_attachments=remove_attachments,
            )
        elif text is not None and uid is not None:
            await send_text(client, uid, text)

    if uid != base.CFG.owner_id:
        log.info("message_callback от не-владельца user_id=%s, игнорирую", uid)
        return
    m = re.fullmatch(r"deliver:(text|image):(\d+)", (payload or "").strip())
    if not m:
        log.warning("message_callback: неизвестный или устаревший payload %r", payload)
        await ans("Кнопка устарела.")
        return

    kind, aid = m.group(1), int(m.group(2))
    result = await dispatch_archive(client, aid, kind)
    state = result.get("state")
    log.info("рассылка записи №%d: формат=%s, состояние=%s, доставлено=%s/%s",
             aid, result.get("kind", kind), state, result.get("ok", 0), result.get("total", 0))
    if (state == "done" and result.get("failed")) or state in ("upload_failed", "busy"):
        # Остались недоставленные: оставляем кнопку выбранного формата для повтора.
        shown = result.get("kind", kind)
        buttons = [[{"type": "callback", "text": "Текст" if shown == "text" else "Картинка",
                     "payload": f"deliver:{shown}:{aid}"}]]
        await ans(dispatch_result_text(result),
                  attachments=[{"type": "inline_keyboard", "payload": {"buttons": buttons}}],
                  remove_attachments=False)
    elif state == "wrong_kind":
        await ans(dispatch_result_text(result), remove_attachments=False)
    else:
        await ans(dispatch_result_text(result), remove_attachments=True)
