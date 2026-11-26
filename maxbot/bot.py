"""Главный цикл: опрос, фоновые задачи, запуск и остановка."""
from __future__ import annotations

import asyncio
import logging
import random
import signal
import sys
import time
from typing import Awaitable, Optional
import httpx
from . import base, transport
from .ai import check_model_vision
from .base import BACKOFF_MAX, ConfigError, MSG, SHUTDOWN_GRACE, load_config, log, redact
from .max_api import AuthError, TransientApiError, check_webhook, display_name, get_updates, parse_message
from .owner import handle_callback, handle_owner
from .people import find_recipient, first_time_stranger, handle_invite_reply, handle_invite_start, handle_recipient_request, has_started, is_recipient, mark_started
from .storage import init_db, load_marker, purge_archive, recipients_for_org, save_marker
from .transport import alert_owner, send_text


# ---------- обработка одного обновления (фоновая задача) ----------
def stranger_text(uid: int, name: str) -> str:
    """Сообщение владельцу о незнакомом пользователе, который написал боту без приглашения."""
    who = f", имя «{name}»" if name else ""
    return (f"Незнакомый пользователь (без приглашения): ID {uid}{who}. "
            "Если это получатель, создайте ему ссылку: /add Имя")


async def process(update: dict, client: httpx.AsyncClient) -> None:
    if update.get("update_type") == "bot_started":
        uid = (update.get("user") or {}).get("user_id")
        payload = (update.get("payload") or "").strip()
        log.info("bot_started: user_id=%s (chat_id=%s)%s", uid, update.get("chat_id"),
                 " по ссылке-приглашению" if payload else "")
        if uid is not None and payload and uid != base.CFG.owner_id:
            await handle_invite_start(client, uid, payload, display_name(update.get("user")))
            return
        if uid is not None:
            first = not has_started(uid)
            mark_started(uid)
            if uid != base.CFG.owner_id:
                rec = find_recipient(str(uid))
                if rec and first:
                    await alert_owner(f"{rec[1]} (ID {uid}) нажал(а) Start: теперь получает рассылку.",
                                      key=f"start:{uid}", every=3600.0)
                elif not rec:
                    await alert_owner(stranger_text(uid, display_name(update.get("user"))),
                                      key=f"stranger:{uid}", every=86400.0)
        return
    if update.get("update_type") == "message_callback":
        await handle_callback(client, update)
        return
    m = parse_message(update)
    if not m or not m["mid"] or m["sender_id"] is None:
        return
    uid = m["sender_id"]

    if uid == base.CFG.owner_id:
        await handle_owner(client, uid, m)
    elif is_recipient(uid):
        mark_started(uid)                            # написал боту, значит диалог открыт
        await handle_recipient_request(client, uid, m["text"])
    else:
        if await handle_invite_reply(client, uid, m["text"]):   # ответ «да» на вопрос «Вы — <имя>?»
            return
        log.info("чужой отправитель user_id=%s", uid)
        if first_time_stranger(uid):
            await send_text(client, uid, MSG["not_invited"])
        await alert_owner(stranger_text(uid, m["sender_name"]), key=f"stranger:{uid}", every=86400.0)


_tasks: set[asyncio.Task] = set()


def spawn(coro: Awaitable[None]) -> asyncio.Task:
    """Фоновая задача обработки события. Ошибка журналируется, владельцу уходит уведомление."""
    async def runner() -> None:
        try:
            await coro
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("обработка события не удалась")
            await alert_owner(f"Ошибка при обработке события: {type(e).__name__}: {e}"[:500],
                              key="task_err", every=300.0)
    t = asyncio.create_task(runner())
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


def backoff_delay(n: int, retry_after: Optional[float] = None) -> float:
    """1, 2, 4, ... секунд до BACKOFF_MAX с разбросом -20%. Retry-After сервера главнее."""
    wait = min(BACKOFF_MAX, 2.0 ** n) * random.uniform(0.8, 1.0)
    if retry_after:
        wait = max(wait, min(retry_after, BACKOFF_MAX))
    return wait


async def poll_loop(client: httpx.AsyncClient, max_polls: Optional[int] = None) -> None:
    """Бесконечный опрос. max_polls нужен только тестам.

    Получили пачку -> запустили обработку -> запомнили marker. Если процесс упадёт до
    сохранения marker, MAX отдаст эту пачку снова."""
    marker = load_marker()
    log.info("long polling запущен, marker=%s, timeout=%s, limit=%s", marker, base.CFG.poll_timeout, base.CFG.poll_limit)
    fails = 0
    polls = 0
    while True:
        started = time.monotonic()
        try:
            data = await get_updates(client, marker)
        except AuthError as e:
            raise SystemExit(f"401: токен MAX_BOT_TOKEN неверен или отозван ({e})")
        except TransientApiError as e:
            wait = backoff_delay(fails, e.retry_after)
            fails += 1
            log.warning("опрос: %s, пауза %.1f с (подряд ошибок: %d)", e, wait, fails)
            if fails >= 5:
                await alert_owner(f"Опрос MAX: {fails} ошибок подряд, последняя: {e}. Бот продолжает попытки.",
                                  key="poll_fail", every=3600.0)
            await transport._sleep(wait)
            continue
        except (httpx.HTTPError, ValueError) as e:   # сеть, таймаут, битый JSON
            wait = backoff_delay(fails)
            fails += 1
            log.warning("опрос: %r, пауза %.1f с (подряд ошибок: %d)", e, wait, fails)
            if fails >= 5:
                await alert_owner(f"Опрос MAX: {fails} ошибок подряд, последняя: {e!r}. Бот продолжает попытки.",
                                  key="poll_fail", every=3600.0)
            await transport._sleep(wait)
            continue
        fails = 0

        updates = [u for u in (data.get("updates") or []) if isinstance(u, dict)]
        raw_marker = data.get("marker")
        try:
            new_marker = int(raw_marker) if raw_marker is not None else None
        except (TypeError, ValueError):
            log.warning("marker неожиданного вида %r: игнорирую", raw_marker)
            new_marker = None
        if new_marker is not None and marker is not None and new_marker < marker:
            log.warning("marker уменьшился (%s -> %s): сдвиг назад игнорирую", marker, new_marker)
            new_marker = None
        for upd in updates:
            spawn(process(upd, client))
        if new_marker is not None and new_marker != marker:
            save_marker(new_marker)
            marker = new_marker
        if updates:
            log.debug("получено обновлений: %d, marker=%s", len(updates), marker)
        elif time.monotonic() - started < 0.2:       # сервер ответил мгновенно и пусто: не крутим CPU
            await transport._sleep(1.0)

        polls += 1
        if max_polls is not None and polls >= max_polls:
            return


async def drain_tasks(grace: float = SHUTDOWN_GRACE) -> None:
    """При остановке даём фоновым задачам закончить, потом отменяем оставшиеся."""
    pending = [t for t in _tasks if not t.done()]
    if not pending:
        return
    log.info("жду завершения задач: %d (до %.0f с)", len(pending), grace)
    _, still = await asyncio.wait(pending, timeout=grace)
    for t in still:
        t.cancel()
    if still:
        await asyncio.gather(*still, return_exceptions=True)
        log.warning("отменено задач: %d (их события потеряны)", len(still))


# ---------- запуск ----------
async def amain() -> None:
    init_db()
    purge_archive()
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    for sig in (signal.SIGINT, signal.SIGTERM):     # Linux/macOS; на Windows Ctrl+C ловит asyncio.run
        try:
            loop.add_signal_handler(sig, main_task.cancel)   # type: ignore[union-attr]
        except (NotImplementedError, RuntimeError, ValueError):
            pass
    async with httpx.AsyncClient() as client:
        transport._http = client
        try:
            await check_webhook(client)
            await check_model_vision(client)
            await alert_owner(f"Бот запущен. Модель: {base.CFG.openrouter_model}. "
                              f"Получателей: {len(recipients_for_org(3))}.",
                              force=True)
            await poll_loop(client)
        finally:
            await drain_tasks()
            transport._http = None
    log.info("остановлено")


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        load_config()
    except ConfigError as e:
        print(f"ОШИБКА НАСТРОЙКИ: {e}", file=sys.stderr)
        return 2
    try:
        asyncio.run(amain())
    except (KeyboardInterrupt, asyncio.CancelledError):
        log.info("остановлено по Ctrl+C / SIGTERM")
    except SystemExit as e:
        if e.code not in (None, 0):
            log.error("%s", redact(str(e.code)))
            return 1
    return 0
