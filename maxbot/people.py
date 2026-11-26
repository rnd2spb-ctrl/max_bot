"""Получатели, персональные приглашения и доставка результатов."""
from __future__ import annotations

import asyncio
import hashlib
import secrets
import time
from pathlib import Path
from typing import Optional
import httpx
from . import base
from .base import MSG, ORG_LABELS, compose_text, fmt_ts, log
from .max_api import upload_image
from .storage import (
    archive_get, archive_rows, db, delivered_to, filter_rows, is_active_recipient,
    paused_count, pending_recipients, q, recipients_for_org, record_delivery,
    set_archive_kind,
)
from .transport import alert_owner, send_image, send_text


def first_time_stranger(user_id: int) -> bool:
    """True, только если чужому ещё не отвечали «только по приглашению»."""
    return db("INSERT OR IGNORE INTO notified (user_id, ts) VALUES (?, ?)", (user_id, time.time())).rowcount == 1


def mark_started(user_id: int) -> None:
    db("INSERT OR REPLACE INTO started (user_id, ts) VALUES (?, ?)", (user_id, time.time()))


def has_started(user_id: int) -> bool:
    return bool(q("SELECT 1 FROM started WHERE user_id = ?", (user_id,)))


# ---------- персональные ссылки-приглашения ----------
# В базе хранится только SHA-256 от токена: сам токен виден владельцу один раз (при создании).
OPEN_INVITE = ("ожидает", "ждёт подтверждения")


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def create_invite(name: str, org: int = 3) -> str:
    """Создаёт одноразовую ссылку с кодом организации."""
    if org not in (1, 2, 3):
        raise ValueError("org должен быть 1, 2 или 3")
    token = secrets.token_urlsafe(16)
    now = time.time()
    db("INSERT INTO invites (name, token_hash, created_ts, expires_ts, status, org) "
       "VALUES (?, ?, ?, ?, 'ожидает', ?)",
       (name, hash_token(token), now, now + base.CFG.invite_ttl_hours * 3600, org))
    return token


def invite_link(token: str) -> str:
    return f"https://max.ru/{base.CFG.bot_name}?start={token}"


def invite_view(status: str, expires_ts: float, user_id: Optional[int]) -> str:
    """Статус приглашения для владельца (срок истечения вычисляется на лету)."""
    if status in OPEN_INVITE and expires_ts < time.time():
        return "истекла"
    if status == "ожидает":
        return f"ожидает, действует до {fmt_ts(expires_ts)}"
    if status == "ждёт подтверждения":
        return f"ждёт подтверждения имени (ID {user_id})"
    if status == "подключён":
        return f"подключён (ID {user_id})"
    return status                                     # отозвана, истекла


def name_busy(name: str) -> Optional[str]:
    """Причина, по которой имя занято, или None."""
    if q("SELECT 1 FROM recipients WHERE lower(name) = lower(?)", (name,)):
        return "уже подключён(а) как получатель"
    if q("SELECT 1 FROM invites WHERE lower(name) = lower(?) AND status IN ('ожидает', 'ждёт подтверждения')",
         (name,)):
        return "уже есть неиспользованная ссылка (чтобы заменить: /newlink имя)"
    return None


def parse_names(text: str) -> list[str]:
    """Имена из текста: каждое с новой строки (пустые строки пропускаются)."""
    return [n.strip() for n in text.splitlines() if n.strip()]


def parse_names_with_org(text: str) -> list[tuple[str, int]]:
    """Каждая строка — имя и необязательный последний код организации 1/2/3."""
    out: list[tuple[str, int]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        head, _, tail = line.rpartition(" ")
        if head and tail in ("1", "2", "3"):
            out.append((head.strip(), int(tail)))
        else:
            out.append((line, 3))
    return out


async def send_links(
    client: httpx.AsyncClient, uid: int, names: list[tuple[str, int]]
) -> None:
    """Создаёт приглашения и одним отчётом показывает успешные ссылки и ошибки.

    Сырые токены не сохраняются в БД и попадают только в этот ответ владельцу.
    Функция общая для /add, /newlink и мастера первоначальной настройки.
    """
    if not base.CFG.bot_name:
        await send_text(client, uid, "Ссылки не созданы: не задано имя бота. Впишите в файл .env строку "
                        "MAX_BOT_NAME=имя_бота (имя из адреса https://max.ru/имя_бота) и перезапустите бота.")
        return

    created: list[tuple[str, int, str]] = []
    failed: list[tuple[str, str]] = []
    warnings: list[str] = []
    for name, org in names:
        tail = name.rpartition(" ")[2]
        if tail.isdigit() and tail not in ("1", "2", "3"):
            warnings.append(
                f"{name}: последний числовой фрагмент похож на ошибочный код; "
                "имя сохранено целиком, назначены обе организации"
            )
        if len(name) > 40:
            failed.append((name, "слишком длинное имя (до 40 знаков)"))
            continue
        busy = name_busy(name)
        if busy:
            failed.append((name, busy))
            continue
        link = invite_link(create_invite(name, org))
        created.append((name, org, link))

    rows = []
    for number, (name, org, link) in enumerate(created, 1):
        rows.append(f"{number:02d} {name} — {ORG_LABELS[org]}\n{link}")
    if warnings:
        rows.append("Проверьте код организации:\n" + "\n".join(f"• {w}" for w in warnings))
    if failed:
        rows.append("Не удалось создать ссылки:\n" + "\n".join(f"• {n}: {r}" for n, r in failed))
    if rows:
        # send_text разбивает длинный отчёт по частям; каждая запись короче лимита MAX.
        await send_text(client, uid, "\n\n".join(rows))


# ---------- получатели, архив, рассылка ----------
def is_recipient(user_id: int) -> bool:
    return bool(q("SELECT 1 FROM recipients WHERE user_id = ?", (user_id,)))


def find_recipient(text: str) -> Optional[tuple[int, str]]:
    text = text.strip()
    if text.isdigit():
        rows = q("SELECT user_id, name FROM recipients WHERE user_id = ?", (int(text),))
    else:
        rows = q("SELECT user_id, name FROM recipients WHERE lower(name) = lower(?)", (text,))
    return rows[0] if rows else None


_dispatch_locks: dict[int, asyncio.Lock] = {}


async def dispatch_archive(client: httpx.AsyncClient, archive_id: int, kind: str) -> dict:
    """Отправляет материал тем получателям организации, кто его ещё не получил.

    Формат (text/image) выбирается один раз и дальше не меняется. Повторный вызов
    досылает только недоставленным, поэтому ту же кнопку можно нажимать снова.
    Одновременно один материал рассылается только одной задачей (замок в памяти).
    Состояния: busy, missing, no_result, wrong_kind, no_recipients, completed,
    upload_failed, done (есть список failed и счётчик paused).
    """
    lock = _dispatch_locks.setdefault(archive_id, asyncio.Lock())
    if lock.locked():
        return {"state": "busy", "kind": kind}
    async with lock:
        row = archive_get(archive_id)
        if row is None:
            return {"state": "missing"}
        ts, title, body, image_path, status, org, stored_kind = row
        if status != "успех":
            return {"state": "no_result"}
        if stored_kind and stored_kind != kind:
            return {"state": "wrong_kind", "kind": stored_kind}

        paused = paused_count(int(org))
        if not recipients_for_org(int(org)):
            return {"state": "no_recipients", "kind": kind, "paused": paused}
        todo = pending_recipients(archive_id, int(org))
        if not todo:
            ok, total = delivered_to(archive_id, int(org))
            return {"state": "completed", "kind": kind, "ok": ok, "total": total,
                    "failed": [], "paused": paused}
        if not stored_kind:
            set_archive_kind(archive_id, kind)

        image_payload = None
        if kind == "image":
            try:
                image_payload = await upload_image(client, Path(image_path))
            except Exception as e:
                log.error("не удалось загрузить картинку архива №%d (%s)", archive_id, type(e).__name__)
                return {"state": "upload_failed", "kind": kind, "paused": paused}

        for uid, name in todo:
            if not is_active_recipient(uid):         # поставлен на паузу или удалён во время рассылки
                log.info("пропуск получателя %s (%s): больше не активен", name, uid)
                continue
            error = None
            try:
                if kind == "text":
                    status_text = await send_text(
                        client, uid, f"Результат от {fmt_ts(ts)}:\n{compose_text(title, body)}")
                else:
                    status_text = await send_image(client, uid, image_payload)
            except Exception as e:
                status_text = "failed"
                error = f"{type(e).__name__}: {e}"[:500]
                log.exception("рассылка архива №%d получателю %s (%s) завершилась исключением",
                              archive_id, name, uid)
            if status_text != "ok" and error is None:
                error = MSG["not_started"] if status_text == "rejected" and not has_started(uid) \
                    else MSG["send_failed"]
            record_delivery(archive_id, uid, "ok" if status_text == "ok" else "fail", error)
            if status_text != "ok":
                log.warning("не доставлено %s (%s), архив №%d: %s", name, uid, archive_id, error)

        ok, total = delivered_to(archive_id, int(org))
        failed = [name for _uid, name in pending_recipients(archive_id, int(org))]
        return {"state": "done", "kind": kind, "ok": ok, "total": total,
                "failed": failed, "paused": paused_count(int(org))}


def delivery_summary(ok: int, total: int, failed: list[str], paused: int = 0) -> str:
    """«Отправлено: N из M. Не доставлено: [имена]. Пропущено (на паузе): K.»"""
    s = f"Отправлено: {ok} из {total}."
    if failed:
        s += " Не доставлено: " + ", ".join(failed) + "."
    if paused:
        s += f" Пропущено (на паузе): {paused}."
    return s


# ---------- запросы получателей ----------
async def handle_recipient_request(client: httpx.AsyncClient, user_id: int, text: str) -> None:
    db("INSERT INTO request_log (ts, user_id, text) VALUES (?, ?, ?)", (time.time(), user_id, text))
    log.info("запрос получателя user_id=%s: %s", user_id, text[:80])
    t = text.strip().lower()
    help_text = "Доступно: «повтори» (последний результат) и «повтори по теме [слово]»."
    if not t.startswith("повтори"):
        await send_text(client, user_id, help_text)
        return
    rest = t[len("повтори"):].strip()
    rows = archive_rows(user_id)
    if rest in ("", "последнее"):
        chosen = rows[:1]
    elif rest.startswith("по теме "):
        chosen = filter_rows(rows, rest[len("по теме "):])[:3]
    else:
        await send_text(client, user_id, help_text)
        return
    if not chosen:
        await send_text(client, user_id, "Ничего не найдено.")
        return
    for r in chosen:
        await send_text(client, user_id, f"Результат от {fmt_ts(r[1])}:\n{compose_text(r[2], r[3])}")


# ---------- приглашения: открытие ссылки и подтверждение имени ----------
async def handle_invite_start(client: httpx.AsyncClient, uid: int, token: str, name: str) -> None:
    """Пользователь открыл персональную ссылку (bot_started с payload)."""
    now = time.time()
    if is_recipient(uid):
        await send_text(client, uid, "Вы уже подключены и получаете результаты.")
        return
    row = q("SELECT id, name, status, expires_ts, user_id FROM invites WHERE token_hash = ?", (hash_token(token),))
    inv = row[0] if row else None
    usable = inv is not None and (inv[2] == "ожидает" or (inv[2] == "ждёт подтверждения" and inv[4] == uid))
    if not usable:
        log.info("неизвестная или занятая ссылка от user_id=%s", uid)
        await send_text(client, uid, "Ссылка недействительна, уже использована или истекла. "
                                     "Попросите отправителя прислать новую.")
        await alert_owner(f"По ссылке-приглашению пришёл неверный или уже использованный токен: "
                          f"ID {uid} ({name or 'без имени'}).", key=f"badlink:{uid}", every=3600.0)
        return
    inv_id, inv_name, status, expires, _ = inv
    if expires < now:
        db("UPDATE invites SET status = 'истекла' WHERE id = ?", (inv_id,))
        await send_text(client, uid, "Срок ссылки истёк. Попросите отправителя прислать новую.")
        return
    db("UPDATE invites SET status = 'ждёт подтверждения', user_id = ? WHERE id = ?", (uid, inv_id))
    log.info("ссылка открыта: приглашение #%s, user_id=%s", inv_id, uid)
    await send_text(client, uid, f"Здравствуйте! Вас приглашают получать результаты работы бота. "
                                 f"Вы — {inv_name}? Ответьте «да», чтобы подтвердить.")


async def handle_invite_reply(client: httpx.AsyncClient, uid: int, text: str) -> bool:
    """Ответ пользователя на вопрос «Вы — <имя>?». True, если сообщение относится к приглашению."""
    row = q("SELECT id, name, expires_ts, org FROM invites WHERE user_id = ? AND status = 'ждёт подтверждения'", (uid,))
    if not row:
        return False
    inv_id, name, expires, org = row[0]
    now = time.time()
    if expires < now:
        db("UPDATE invites SET status = 'истекла' WHERE id = ?", (inv_id,))
        await send_text(client, uid, "Срок ссылки истёк. Попросите отправителя прислать новую.")
        return True
    if text.strip().lower() != "да":
        await send_text(client, uid, f"Чтобы подтвердить, что вы — {name}, ответьте «да».")
        return True
    db("UPDATE invites SET status = 'подключён', used_ts = ? WHERE id = ?", (now, inv_id))
    db("INSERT OR IGNORE INTO recipients (user_id, name, active, org) VALUES (?, ?, 1, ?)",
       (uid, name, org))
    mark_started(uid)
    log.info("получатель подключён по приглашению #%s: user_id=%s", inv_id, uid)
    await send_text(client, uid, "Готово, вы подключены: будете получать результаты.")
    await alert_owner(f"{name} (ID {uid}) подключился(ась) по ссылке.", key=f"linked:{inv_id}", every=60.0)
    return True
