"""SQLite: настройки, получатели, архив, отметки доставки."""
from __future__ import annotations

import hashlib
import sqlite3
import time
from pathlib import Path
from typing import Any, Optional
from . import base
from .base import DEFAULT_PROMPT, log, parse_date


# ---------- база данных (SQLite) ----------
_db: Optional[sqlite3.Connection] = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS notified (user_id INTEGER PRIMARY KEY, ts REAL);
CREATE TABLE IF NOT EXISTS started (user_id INTEGER PRIMARY KEY, ts REAL);
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS recipients (
    user_id INTEGER PRIMARY KEY, name TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1,
    org INTEGER NOT NULL DEFAULT 3);
CREATE TABLE IF NOT EXISTS archive (
    id INTEGER PRIMARY KEY AUTOINCREMENT, ts REAL NOT NULL, title TEXT,
    text TEXT, image_path TEXT, status TEXT NOT NULL,
    org INTEGER NOT NULL DEFAULT 3,
    kind TEXT);                        -- формат рассылки: text | image (выбирается один раз)
CREATE TABLE IF NOT EXISTS deliveries (
    archive_id INTEGER NOT NULL, recipient_id INTEGER NOT NULL,
    status TEXT NOT NULL,              -- ok | fail
    error TEXT, ts REAL NOT NULL,
    PRIMARY KEY (archive_id, recipient_id));
CREATE TABLE IF NOT EXISTS request_log (ts REAL, user_id INTEGER, text TEXT);
CREATE TABLE IF NOT EXISTS invites (
    id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE,
    created_ts REAL NOT NULL, expires_ts REAL NOT NULL,
    status TEXT NOT NULL,              -- ожидает | ждёт подтверждения | подключён | отозвана | истекла
    user_id INTEGER, used_ts REAL, org INTEGER NOT NULL DEFAULT 3);
CREATE TABLE IF NOT EXISTS images (
    hash TEXT PRIMARY KEY, ts REAL NOT NULL, archive_id INTEGER);
"""


def _lower_unicode(value: Any) -> Any:
    return value.lower() if isinstance(value, str) else value


def init_db(path: Optional[str] = None) -> None:
    """Открывает (создаёт) базу. Вызывается один раз при старте."""
    global _db
    if _db is not None:
        _db.close()
    _db = sqlite3.connect(path or base.CFG.db_path, check_same_thread=False)
    # Встроенный lower() в SQLite понимает только латиницу: «анна» не находила «Анна».
    # Подменяем его версией Python, которая работает с кириллицей и любым Unicode.
    _db.create_function("lower", 1, _lower_unicode, deterministic=True)
    _db.execute("PRAGMA busy_timeout = 30000")
    _db.executescript(SCHEMA)
    _db.commit()


def _conn() -> sqlite3.Connection:
    if _db is None:
        raise RuntimeError("база данных не открыта: вызовите init_db()")
    return _db


def db(sql: str, params: tuple = ()) -> sqlite3.Cursor:
    c = _conn()
    cur = c.execute(sql, params)
    c.commit()
    return cur


def q(sql: str, params: tuple = ()) -> list[tuple]:
    return _conn().execute(sql, params).fetchall()


def get_setting(key: str) -> Optional[str]:
    rows = q("SELECT value FROM settings WHERE key = ?", (key,))
    return rows[0][0] if rows else None


def set_setting(key: str, value: str) -> None:
    db("INSERT INTO settings (key, value) VALUES (?, ?) "
       "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (key, value))


def del_setting(key: str) -> None:
    db("DELETE FROM settings WHERE key = ?", (key,))


def load_marker() -> Optional[int]:
    v = get_setting("polling_marker")
    return int(v) if v else None


def save_marker(marker: int) -> None:
    set_setting("polling_marker", str(marker))


def get_prompt() -> str:
    return get_setting("prompt") or DEFAULT_PROMPT


# ---------- получатели ----------
def recipients_for_org(target_org: int) -> list[tuple[int, str]]:
    """Активные получатели, чья организация пересекается с целевой маской."""
    return q(
        "SELECT user_id, name FROM recipients "
        "WHERE active = 1 AND (org & ?) != 0 ORDER BY name",
        (target_org,),
    )


def is_active_recipient(user_id: int) -> bool:
    return bool(q("SELECT 1 FROM recipients WHERE user_id = ? AND active = 1", (user_id,)))


def paused_count(target_org: int) -> int:
    """Сколько получателей организации сейчас на паузе."""
    return int(q("SELECT COUNT(*) FROM recipients WHERE active = 0 AND (org & ?) != 0",
                 (target_org,))[0][0])


# ---------- архив ----------
def archive_add(
    ts: float, title: str, text: str, image_path: str, status: str, org: int = 3,
) -> int:
    return int(db(
        "INSERT INTO archive (ts, title, text, image_path, status, org) VALUES (?, ?, ?, ?, ?, ?)",
        (ts, title, text, image_path, status, org)
    ).lastrowid)


def archive_get(archive_id: int) -> Optional[tuple]:
    """(ts, title, text, image_path, status, org, kind) или None."""
    rows = q("SELECT ts, title, text, image_path, status, org, kind FROM archive WHERE id = ?",
             (archive_id,))
    return rows[0] if rows else None


def set_archive_kind(archive_id: int, kind: str) -> None:
    db("UPDATE archive SET kind = ? WHERE id = ?", (kind, archive_id))


# ---------- отметки доставки ----------
def pending_recipients(archive_id: int, target_org: int) -> list[tuple[int, str]]:
    """Активные получатели организации, которым материал ещё не доставлен."""
    return q(
        "SELECT r.user_id, r.name FROM recipients r "
        "WHERE r.active = 1 AND (r.org & ?) != 0 AND NOT EXISTS ("
        "SELECT 1 FROM deliveries d WHERE d.archive_id = ? AND d.recipient_id = r.user_id "
        "AND d.status = 'ok') ORDER BY r.name",
        (target_org, archive_id),
    )


def record_delivery(archive_id: int, recipient_id: int, status: str,
                    error: Optional[str] = None) -> None:
    if status not in ("ok", "fail"):
        raise ValueError(f"неизвестный статус доставки: {status}")
    db("INSERT OR REPLACE INTO deliveries (archive_id, recipient_id, status, error, ts) "
       "VALUES (?, ?, ?, ?, ?)", (archive_id, recipient_id, status, error, time.time()))


def delivered_to(archive_id: int, target_org: int) -> tuple[int, int]:
    """(получили, всего активных адресатов) для записи архива."""
    total = len(recipients_for_org(target_org))
    pending = len(pending_recipients(archive_id, target_org))
    return total - pending, total


# ---------- картинки: сравнение по хешу SHA-256 ----------
def image_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def image_known(digest: str) -> bool:
    return bool(q("SELECT 1 FROM images WHERE hash = ?", (digest,)))


def image_store(digest: str, ts: float, aid: int) -> None:
    db("INSERT OR IGNORE INTO images (hash, ts, archive_id) VALUES (?, ?, ?)", (digest, ts, aid))


def archive_rows(recipient_id: Optional[int] = None) -> list[tuple]:
    """Записи от новых к старым. Для получателя: только адресованные ему и доставленные."""
    if recipient_id is None:
        return q("SELECT id, ts, title, text, status FROM archive ORDER BY id DESC")
    return q("SELECT id, ts, title, text, status FROM archive WHERE status = 'успех' AND id IN "
             "(SELECT archive_id FROM deliveries WHERE recipient_id = ? AND status = 'ok') ORDER BY id DESC",
             (recipient_id,))


def filter_rows(rows: list[tuple], query: str) -> list[tuple]:
    """Поиск по дате (ДД.ММ.ГГГГ или ГГГГ-ММ-ДД) либо по слову в заголовке и тексте."""
    query = query.strip()
    d = parse_date(query)
    if d:
        return [r for r in rows if d[0] <= r[1] < d[1]]
    low = query.lower()
    return [r for r in rows if low in (r[2] or "").lower() or low in (r[3] or "").lower()]


def purge_archive() -> None:
    """Архив хранится ARCHIVE_DAYS дней: удаляем записи и файлы старше срока."""
    cutoff = time.time() - base.CFG.archive_days * 86400
    for aid, path in q("SELECT id, image_path FROM archive WHERE ts < ?", (cutoff,)):
        if path:
            try:
                Path(path).unlink(missing_ok=True)
            except OSError as e:
                log.warning("не удалось удалить файл %s: %r", path, e)
        db("DELETE FROM deliveries WHERE archive_id = ?", (aid,))
        db("DELETE FROM archive WHERE id = ?", (aid,))
    db("DELETE FROM images WHERE ts < ?", (cutoff,))
