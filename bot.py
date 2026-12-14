#!/usr/bin/env python3
"""
Velés Task Bot

Що робить:
  1. Сидить у робочих групах Telegram і зберігає повідомлення;
     голосові та відеоповідомлення розшифровує в текст.
  2. За розкладом або за командою /tasks віддає нові повідомлення Claude,
     який виділяє задачі та зустрічі для Миколи й Арії.
  3. Надсилає власнику в приватний чат список чернеток: кожну можна
     відредагувати, перепризначити, поставити дедлайн або видалити.
  4. Після кнопки «Перенести в Asana» створює задачі в поточному тижневому
     проєкті «SIROMAHA дд/мм», у секціях «Задачі …» / «Зустрічі …».

У групах бот нічого не пише. Усе керування тільки в приватному чаті власника.
"""
from __future__ import annotations

import asyncio
import html
import logging
import os
import re
import sqlite3
import time
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Iterable, Optional
from zoneinfo import ZoneInfo

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramAPIError, TelegramBadRequest
from aiogram.filters import Command
from aiogram.types import (
    CallbackQuery,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

log = logging.getLogger("veles-task-bot")

WEEKDAYS = ["понеділок", "вівторок", "середа", "четвер", "п'ятниця", "субота", "неділя"]
WEEKDAYS_SHORT = ["пн", "вт", "ср", "чт", "пт", "сб", "нд"]
GROUP_TYPES = {"group", "supergroup"}
MAX_MESSAGE_CHARS = 2000      # довші повідомлення обрізаються
MAX_TRANSCRIPT_CHARS = 8000   # розшифровка голосового може бути довшою
TELEGRAM_DOWNLOAD_LIMIT = 20 * 1024 * 1024   # більші файли Telegram ботам не віддає
CHUNK_CHARS = 50_000          # скільки тексту чату йде в один запит до Claude
CONTEXT_MESSAGES = 15         # скільки попередніх повідомлень додаємо для контексту
KNOWN_TITLES_DAYS = 7         # за скільки днів пам'ятаємо вже записані задачі
ASANA_API = "https://app.asana.com/api/1.0"


# --------------------------------------------------------------------------- #
# Налаштування
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class Person:
    key: str                  # службовий ключ: mykola / ariya
    label: str                # як показувати в Telegram
    aliases: tuple[str, ...]  # як людину називають у чатах
    asana_gid: str            # користувач в Asana
    stem: str                 # фрагмент назви секції в Asana ("микол", "арі")


@dataclass
class Config:
    bot_token: str
    owner_id: int
    anthropic_key: str
    model: str
    asana_token: str
    workspace_gid: str
    project_prefix: str
    people: dict[str, Person]
    digest_times: list[tuple[int, int]]
    tz: ZoneInfo
    db_path: str
    set_assignee: bool = True
    retention_days: int = 14
    # розшифровка голосових (порожній ключ — вимкнено)
    stt_key: str = ""
    stt_base_url: str = "https://api.openai.com/v1"
    stt_model: str = "gpt-transcribe"
    stt_languages: tuple[str, ...] = ("uk",)
    stt_keywords: tuple[str, ...] = ()
    stt_max_seconds: int = 600


def load_dotenv(path: str = ".env") -> None:
    """Для локального запуску: підхопити змінні з файлу .env, якщо він є."""
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def _secret(name: str) -> str:
    """Ключ із середовища; прочерк чи «none» означає «ключа немає»."""
    value = _env(name)
    return "" if value.lower() in {"-", "—", "0", "none", "no", "skip", "ні", "нема"} else value


def _split(value: str) -> tuple[str, ...]:
    return tuple(x.strip() for x in value.split(",") if x.strip())


def parse_times(value: str) -> list[tuple[int, int]]:
    """'13:00, 19:00' -> [(13, 0), (19, 0)]"""
    out: list[tuple[int, int]] = []
    for part in value.split(","):
        m = re.fullmatch(r"\s*(\d{1,2})[:.](\d{2})\s*", part)
        if m and 0 <= int(m.group(1)) <= 23 and 0 <= int(m.group(2)) <= 59:
            out.append((int(m.group(1)), int(m.group(2))))
    return sorted(set(out))


def load_config() -> Config:
    load_dotenv()
    missing = [n for n in ("TELEGRAM_BOT_TOKEN", "ANTHROPIC_API_KEY", "ASANA_TOKEN") if not _env(n)]
    if missing:
        raise SystemExit("Не задано змінні середовища: " + ", ".join(missing))
    try:
        tz = ZoneInfo(_env("BOT_TZ", "Europe/Kyiv"))
    except Exception:
        tz = ZoneInfo("Europe/Kiev")
    people = {
        "mykola": Person(
            "mykola", "Микола",
            _split(_env("MYKOLA_ALIASES", "Микола, Mykola, Кучерявий")),
            _env("ASANA_MYKOLA_GID", "1206590948278720"), "микол",
        ),
        "ariya": Person(
            "ariya", "Арія",
            _split(_env("ARIYA_ALIASES", "Арія, Ariya, Анастасія, Anastasiia, CHERA")),
            _env("ASANA_ARIYA_GID", "1218781253932754"), "арі",
        ),
    }
    owner = _env("OWNER_TELEGRAM_ID", "0")
    return Config(
        bot_token=_env("TELEGRAM_BOT_TOKEN"),
        owner_id=int(owner) if owner.lstrip("-").isdigit() else 0,
        anthropic_key=_env("ANTHROPIC_API_KEY"),
        model=_env("CLAUDE_MODEL", "claude-sonnet-5-5"),
        asana_token=_env("ASANA_TOKEN"),
        workspace_gid=_env("ASANA_WORKSPACE_GID", "1218788201167719"),
        project_prefix=_env("ASANA_PROJECT_PREFIX", "SIROMAHA"),
        people=people,
        digest_times=parse_times(_env("DIGEST_TIMES", "19:00")),
        tz=tz,
        db_path=_env("DB_PATH", "data/bot.db"),
        set_assignee=_env("ASANA_SET_ASSIGNEE", "true").lower() in ("1", "true", "yes", "так"),
        retention_days=int(_env("RETENTION_DAYS", "14") or 14),
        stt_key=_secret("STT_API_KEY"),
        stt_base_url=_env("STT_BASE_URL", "https://api.openai.com/v1").rstrip("/"),
        stt_model=_env("STT_MODEL", "gpt-transcribe"),
        stt_languages=_split(_env("STT_LANGUAGES", "uk")),
        stt_keywords=_split(_env("STT_KEYWORDS", "Козак Сіромаха, Байрак, Велес, Арія, Asana")),
        stt_max_seconds=int(_env("STT_MAX_SECONDS", "600") or 600),
    )


# --------------------------------------------------------------------------- #
# База даних (SQLite)
# --------------------------------------------------------------------------- #

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id     INTEGER NOT NULL,
    chat_title  TEXT,
    message_id  INTEGER NOT NULL,
    user_id     INTEGER,
    user_name   TEXT,
    text        TEXT NOT NULL,
    reply_to    INTEGER,
    ts          INTEGER NOT NULL,
    processed   INTEGER NOT NULL DEFAULT 0,
    UNIQUE (chat_id, message_id)
);
CREATE TABLE IF NOT EXISTS tasks (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    title              TEXT NOT NULL,
    notes              TEXT NOT NULL DEFAULT '',
    assignee           TEXT NOT NULL,
    kind               TEXT NOT NULL DEFAULT 'task',
    due_on             TEXT,
    chat_id            INTEGER,
    chat_title         TEXT,
    source_message_id  INTEGER,
    status             TEXT NOT NULL DEFAULT 'draft',
    card_message_id    INTEGER,
    asana_gid          TEXT,
    asana_url          TEXT,
    created_ts         INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS chats (
    chat_id  INTEGER PRIMARY KEY,
    title    TEXT,
    active   INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS kv (
    key    TEXT PRIMARY KEY,
    value  TEXT
);
"""

TASK_FIELDS = {
    "title", "notes", "assignee", "kind", "due_on", "status",
    "card_message_id", "asana_gid", "asana_url",
}


class DB:
    def __init__(self, path: str):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)
        self.conn.commit()

    def _exec(self, sql: str, args: Iterable[Any] = ()) -> sqlite3.Cursor:
        cur = self.conn.execute(sql, tuple(args))
        self.conn.commit()
        return cur

    # --- прості налаштування/стан ---
    def get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = self.conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else default

    def set(self, key: str, value: Optional[str]) -> None:
        if value is None:
            self._exec("DELETE FROM kv WHERE key = ?", (key,))
        else:
            self._exec(
                "INSERT INTO kv (key, value) VALUES (?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    # --- чати ---
    def upsert_chat(self, chat_id: int, title: str, active: int = 1) -> None:
        self._exec(
            "INSERT INTO chats (chat_id, title, active) VALUES (?, ?, ?) "
            "ON CONFLICT(chat_id) DO UPDATE SET title = excluded.title, active = excluded.active",
            (chat_id, title, active),
        )

    def set_chat_active(self, chat_id: int, active: int) -> None:
        self._exec("UPDATE chats SET active = ? WHERE chat_id = ?", (active, chat_id))

    def chats(self) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM chats ORDER BY title").fetchall()

    # --- повідомлення ---
    def save_message(self, chat_id: int, chat_title: str, message_id: int, user_id: Optional[int],
                     user_name: str, text: str, reply_to: Optional[int], ts: int) -> None:
        self._exec(
            "INSERT OR IGNORE INTO messages "
            "(chat_id, chat_title, message_id, user_id, user_name, text, reply_to, ts) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (chat_id, chat_title, message_id, user_id, user_name, text, reply_to, ts),
        )

    def update_message_text(self, chat_id: int, message_id: int, text: str) -> None:
        self._exec(
            "UPDATE messages SET text = ? WHERE chat_id = ? AND message_id = ? AND processed = 0",
            (text, chat_id, message_id),
        )

    def unprocessed(self) -> list[sqlite3.Row]:
        return self.conn.execute(
            "SELECT * FROM messages WHERE processed = 0 ORDER BY chat_id, message_id"
        ).fetchall()

    def context_before(self, chat_id: int, row_id: int, limit: int) -> list[sqlite3.Row]:
        rows = self.conn.execute(
            "SELECT * FROM messages WHERE chat_id = ? AND id < ? AND processed = 1 "
            "ORDER BY id DESC LIMIT ?",
            (chat_id, row_id, limit),
        ).fetchall()
        return list(reversed(rows))

    def mark_processed(self, ids: list[int]) -> None:
        self.conn.executemany("UPDATE messages SET processed = 1 WHERE id = ?", [(i,) for i in ids])
        self.conn.commit()

    def purge_messages(self, older_than_ts: int) -> None:
        self._exec("DELETE FROM messages WHERE processed = 1 AND ts < ?", (older_than_ts,))

    # --- задачі ---
    def add_task(self, title: str, notes: str, assignee: str, kind: str, due_on: Optional[str],
                 chat_id: int, chat_title: str, source_message_id: Optional[int]) -> int:
        cur = self._exec(
            "INSERT INTO tasks (title, notes, assignee, kind, due_on, chat_id, chat_title, "
            "source_message_id, created_ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (title, notes, assignee, kind, due_on, chat_id, chat_title, source_message_id,
             int(time.time())),
        )
        return int(cur.lastrowid)

    def task(self, task_id: int) -> Optional[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone()

    def drafts(self) -> list[sqlite3.Row]:
        return self.conn.execute("SELECT * FROM tasks WHERE status = 'draft' ORDER BY id").fetchall()

    def update_task(self, task_id: int, **fields: Any) -> None:
        bad = set(fields) - TASK_FIELDS
        if bad:
            raise ValueError(f"Невідомі поля задачі: {bad}")
        sets = ", ".join(f"{k} = ?" for k in fields)
        self._exec(f"UPDATE tasks SET {sets} WHERE id = ?", [*fields.values(), task_id])

    def known_titles(self, since_ts: int) -> list[str]:
        rows = self.conn.execute(
            # і видалені теж: якщо власник прибрав задачу, не пропонуємо її знову
            "SELECT title FROM tasks WHERE created_ts >= ? ORDER BY id",
            (since_ts,),
        ).fetchall()
        return [r["title"] for r in rows]


# --------------------------------------------------------------------------- #
# Допоміжні функції (без мережі, покриті тестами)
# --------------------------------------------------------------------------- #

def esc(text: Any) -> str:
    return html.escape(str(text or ""), quote=False)


def norm_title(title: str) -> str:
    return re.sub(r"[\W_]+", " ", title.lower()).strip()


def sender_name(m: Message) -> str:
    if m.sender_chat and (not m.from_user or m.from_user.is_bot):
        return m.sender_chat.title or "Канал"
    if m.from_user:
        name = m.from_user.full_name
        if m.from_user.username:
            name += f" (@{m.from_user.username})"
        return name
    return "Невідомо"


def describe_message(m: Message) -> Optional[str]:
    """Текст повідомлення для стенограми. None — зберігати нічого."""
    text = (m.text or m.caption or "").strip()
    marker = ""
    if m.voice:
        marker = "[голосове повідомлення]"
    elif m.video_note:
        marker = "[відеоповідомлення]"
    elif m.photo:
        marker = "[фото]"
    elif m.document:
        marker = f"[файл: {m.document.file_name or 'без назви'}]"
    elif m.video:
        marker = "[відео]"
    elif m.audio:
        marker = "[аудіо]"
    elif m.poll:
        marker = f"[опитування: {m.poll.question}]"
    elif m.location:
        marker = "[геолокація]"
    elif m.contact:
        marker = "[контакт]"
    if m.forward_origin:
        marker = f"[переслано] {marker}".strip()
    out = f"{marker} {text}".strip()
    return out[:MAX_MESSAGE_CHARS] or None


def format_line(row: Any, tz: ZoneInfo) -> str:
    dt = datetime.fromtimestamp(row["ts"], tz)
    head = f"#{row['message_id']} [{WEEKDAYS_SHORT[dt.weekday()]} {dt:%d.%m %H:%M}] {row['user_name'] or 'Невідомо'}"
    if row["reply_to"]:
        head += f" (відповідь на #{row['reply_to']})"
    return f"{head}: {row['text']}"


def split_chunks(rows: list[Any], limit: int = CHUNK_CHARS) -> list[list[Any]]:
    chunks: list[list[Any]] = []
    current: list[Any] = []
    size = 0
    for row in rows:
        length = len(row["text"]) + 60
        if current and size + length > limit:
            chunks.append(current)
            current, size = [], 0
        current.append(row)
        size += length
    if current:
        chunks.append(current)
    return chunks


def message_link(chat_id: Optional[int], message_id: Optional[int]) -> Optional[str]:
    """Посилання на повідомлення працює лише для супергруп (id починається з -100)."""
    s = str(chat_id or "")
    if s.startswith("-100") and message_id:
        return f"https://t.me/c/{s[4:]}/{message_id}"
    return None


def valid_iso_date(value: Any) -> Optional[str]:
    if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return None
    try:
        date.fromisoformat(value)
    except ValueError:
        return None
    return value


def format_due(due_on: Optional[str]) -> str:
    if not due_on:
        return "без дедлайну"
    d = date.fromisoformat(due_on)
    return f"{WEEKDAYS_SHORT[d.weekday()]} {d:%d.%m}"


class DueParseError(ValueError):
    pass


def parse_due(text: str, today: date) -> Optional[str]:
    """Розбирає дедлайн, який власник ввів руками. Повертає YYYY-MM-DD або None (прибрати)."""
    t = text.strip().lower().rstrip(".")
    if t in ("-", "—", "ні", "без", "без дедлайну", "прибрати"):
        return None
    words = {"сьогодні": 0, "завтра": 1, "післязавтра": 2}
    if t in words:
        return (today + timedelta(days=words[t])).isoformat()
    for names in (WEEKDAYS, WEEKDAYS_SHORT, ["понеділок", "вівторок", "середу", "четвер", "п'ятницю", "суботу", "неділю"]):
        if t in names:
            delta = (names.index(t) - today.weekday()) % 7
            return (today + timedelta(days=delta)).isoformat()
    m = re.fullmatch(r"(\d{1,2})[./](\d{1,2})(?:[./](\d{2}|\d{4}))?", t)
    if not m:
        raise DueParseError(text)
    day, month = int(m.group(1)), int(m.group(2))
    try:
        if m.group(3):
            year = int(m.group(3))
            year += 2000 if year < 100 else 0
            return date(year, month, day).isoformat()
        d = date(today.year, month, day)
        if d < today - timedelta(days=60):   # «05.01», сказане в грудні, — це вже наступний рік
            d = date(today.year + 1, month, day)
        return d.isoformat()
    except ValueError as exc:
        raise DueParseError(text) from exc


def next_run(now: datetime, times: list[tuple[int, int]]) -> Optional[datetime]:
    if not times:
        return None
    for h, m in times:
        candidate = now.replace(hour=h, minute=m, second=0, microsecond=0)
        if candidate > now:
            return candidate
    h, m = times[0]
    return (now + timedelta(days=1)).replace(hour=h, minute=m, second=0, microsecond=0)


def clean_tasks(raw: Any, people: dict[str, Person], valid_message_ids: set[int],
                known_titles: Iterable[str]) -> list[dict[str, Any]]:
    """Перевіряє те, що повернув Claude: викидає сміття й дублікати."""
    seen = {norm_title(t) for t in known_titles}
    out: list[dict[str, Any]] = []
    for item in raw if isinstance(raw, list) else []:
        if not isinstance(item, dict):
            continue
        assignee = str(item.get("assignee") or "").strip().lower()
        title = re.sub(r"\s+", " ", str(item.get("title") or "")).strip()
        if assignee not in people or not title:
            continue
        key = norm_title(title)
        if not key or key in seen:
            continue
        seen.add(key)
        source = item.get("source_message_id")
        out.append({
            "assignee": assignee,
            "kind": "meeting" if item.get("kind") == "meeting" else "task",
            "title": title[:200],
            "notes": str(item.get("notes") or "").strip()[:1500],
            "due_on": valid_iso_date(item.get("due_on")),
            "source_message_id": source if isinstance(source, int) and source in valid_message_ids else None,
        })
    return out


def pick_project(projects: list[dict[str, Any]], prefix: str, today: date) -> Optional[dict[str, Any]]:
    """Поточний тижневий проєкт: «<prefix> дд/мм» з найпізнішою датою, що вже настала."""
    pattern = re.compile(rf"^\s*{re.escape(prefix)}\s+(\d{{1,2}})[/.](\d{{1,2}})\s*$", re.IGNORECASE)
    dated: list[tuple[date, dict[str, Any]]] = []
    for p in projects:
        m = pattern.match(p.get("name") or "")
        if not m:
            continue
        day, month = int(m.group(1)), int(m.group(2))
        best: Optional[date] = None
        for year in (today.year - 1, today.year, today.year + 1):   # у назві немає року
            try:
                d = date(year, month, day)
            except ValueError:
                continue
            if best is None or abs((d - today).days) < abs((best - today).days):
                best = d
        if best:
            dated.append((best, p))
    if not dated:
        return None
    past = [x for x in dated if x[0] <= today]
    if past:
        return max(past, key=lambda x: x[0])[1]
    return min(dated, key=lambda x: x[0])[1]


def pick_section(sections: list[dict[str, Any]], person: Person, kind: str) -> Optional[str]:
    """Секція «Задачі Микола» / «Зустрічі Арія» тощо. Для зустрічі без своєї секції — «Задачі …»."""
    def find(word: str) -> Optional[str]:
        for s in sections:
            name = (s.get("name") or "").lower()
            if word in name and person.stem in name:
                return s["gid"]
        return None
    if kind == "meeting":
        return find("зустріч") or find("задач")
    return find("задач")


def system_prompt(cfg: Config) -> str:
    people = "\n".join(
        f"- {p.key} — {p.label} (у чатах може називатися: {', '.join(p.aliases)})"
        for p in cfg.people.values()
    )
    return f"""Ти — асистент продюсерської команди. Тобі дають фрагмент переписки з робочого Telegram-чату. Знайди в ньому конкретні задачі та зустрічі для людей зі списку нижче й збережи їх інструментом save_tasks.

Люди:
{people}

Що записувати:
- пряме доручення чи прохання до цієї людини («зроби», «надішли», «перевір», «домовся»);
- обіцянку самої людини («я зроблю», «беру на себе», «напишу їм завтра»);
- домовленість, з якої для цієї людини випливає конкретна дія;
- призначену зустріч чи дзвінок за її участі — це kind="meeting".

Що НЕ записувати: обговорення без рішення; питання без доручення; уже виконане («зробив», «надіслала», «готово»); вітання та побутові репліки; задачі для інших людей, якщо нікого зі списку прямо не просили це проконтролювати.

Правила:
- Нічого не вигадуй. Кожна задача спирається на конкретне повідомлення; його номер (число після #) постав у source_message_id.
- Одна дія — одна задача. Уточнення й повтори тієї самої задачі об'єднуй в одну.
- title: коротко, українською, з дієслова в інфінітиві («Надіслати…», «Узгодити…»), до 90 символів, без імені виконавця. Для зустрічі: «ДД.ММ ГГ:ХВ Тема», якщо час відомий.
- notes: 1–2 речення контексту (хто просив, деталі, суми, посилання) або порожній рядок.
- due_on: дата YYYY-MM-DD лише тоді, коли строк названо прямо («до п'ятниці», «завтра», «18-го»). Відносні дати рахуй від дати повідомлення. Якщо строку немає — null. Для зустрічі due_on — дата зустрічі.
- assignee: хто має це зробити. Якщо з переписки не зрозуміло, кому з людей зі списку це доручено, — не записуй.
- Рядки з позначкою [голосове] або [відеоповідомлення] — автоматична розшифровка мовлення: у ній можливі помилки в іменах і назвах, зважай на контекст.
- Не повторюй задачі з блоку «Уже записано».
- Якщо задач немає, передай порожній список."""


def tool_schema(cfg: Config) -> dict[str, Any]:
    return {
        "name": "save_tasks",
        "description": "Зберегти задачі та зустрічі, знайдені в переписці.",
        "input_schema": {
            "type": "object",
            "properties": {
                "tasks": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "assignee": {"type": "string", "enum": list(cfg.people)},
                            "kind": {"type": "string", "enum": ["task", "meeting"]},
                            "title": {"type": "string"},
                            "notes": {"type": "string"},
                            "due_on": {"type": ["string", "null"], "description": "YYYY-MM-DD або null"},
                            "source_message_id": {"type": ["integer", "null"]},
                        },
                        "required": ["assignee", "kind", "title"],
                    },
                }
            },
            "required": ["tasks"],
        },
    }


def user_prompt(cfg: Config, chat_title: str, context: list[Any], rows: list[Any],
                known: list[str], today: date) -> str:
    parts = [f"Сьогодні: {WEEKDAYS[today.weekday()]}, {today:%d.%m.%Y}.", f"Чат: «{chat_title}»", ""]
    if context:
        parts.append("Попередні повідомлення (лише для контексту, їх уже опрацьовано):")
        parts.extend(format_line(r, cfg.tz) for r in context)
        parts.append("")
    parts.append("Нові повідомлення (шукай задачі тут):")
    parts.extend(format_line(r, cfg.tz) for r in rows)
    if known:
        parts.append("")
        parts.append("Уже записано (не дублюй):")
        parts.extend(f"- {t}" for t in known[-80:])
    return "\n".join(parts)


# --------------------------------------------------------------------------- #
# Asana
# --------------------------------------------------------------------------- #

class AsanaError(Exception):
    pass


class AsanaClient:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._session: Optional[aiohttp.ClientSession] = None
        self._project_cache: tuple[float, Optional[dict[str, Any]]] = (0.0, None)

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    async def _request(self, method: str, path: str, params: Optional[dict[str, Any]] = None,
                       json: Optional[dict[str, Any]] = None) -> Any:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={"Authorization": f"Bearer {self.cfg.asana_token}", "Accept": "application/json"},
                timeout=aiohttp.ClientTimeout(total=30),
            )
        async with self._session.request(method, ASANA_API + path, params=params, json=json) as resp:
            try:
                body = await resp.json(content_type=None)
            except Exception:
                body = {}
            if resp.status >= 400:
                errors = (body or {}).get("errors") or [{}]
                raise AsanaError(errors[0].get("message") or f"HTTP {resp.status}")
            return body

    async def projects(self) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        params: dict[str, Any] = {
            "workspace": self.cfg.workspace_gid, "archived": "false",
            "opt_fields": "name,permalink_url", "limit": 100,
        }
        while True:
            body = await self._request("GET", "/projects", params=params)
            out.extend(body.get("data") or [])
            nxt = (body.get("next_page") or {}).get("offset")
            if not nxt:
                return out
            params["offset"] = nxt

    async def current_project(self, today: date, fresh: bool = False) -> dict[str, Any]:
        cached_at, cached = self._project_cache
        if cached and not fresh and time.time() - cached_at < 600:
            return cached
        project = pick_project(await self.projects(), self.cfg.project_prefix, today)
        if not project:
            raise AsanaError(f"не знайшов проєкт «{self.cfg.project_prefix} дд/мм»")
        self._project_cache = (time.time(), project)
        return project

    async def sections(self, project_gid: str) -> list[dict[str, Any]]:
        body = await self._request("GET", f"/projects/{project_gid}/sections", params={"opt_fields": "name"})
        return body.get("data") or []

    async def create_task(self, project_gid: str, name: str, notes: str, due_on: Optional[str],
                          assignee_gid: Optional[str], section_gid: Optional[str]) -> dict[str, Any]:
        data: dict[str, Any] = {"name": name, "notes": notes, "projects": [project_gid]}
        if due_on:
            data["due_on"] = due_on
        if assignee_gid:
            data["assignee"] = assignee_gid
        body = await self._request("POST", "/tasks", params={"opt_fields": "permalink_url"}, json={"data": data})
        task = body["data"]
        if section_gid:
            try:
                await self._request("POST", f"/sections/{section_gid}/addTask", json={"data": {"task": task["gid"]}})
            except AsanaError as exc:   # задача вже створена, просто лежить поза секцією
                log.warning("Не вдалося покласти задачу %s у секцію: %s", task.get("gid"), exc)
        return task


# --------------------------------------------------------------------------- #
# Розшифровка голосових
# --------------------------------------------------------------------------- #

class SpeechError(Exception):
    pass


class SpeechToText:
    """Надсилає аудіо на /audio/transcriptions (OpenAI або сумісний сервіс) і повертає текст."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._session: Optional[aiohttp.ClientSession] = None

    @property
    def enabled(self) -> bool:
        return bool(self.cfg.stt_key)

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    async def _post(self, data: bytes, filename: str, mime: str, hints: bool) -> tuple[int, Any]:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                headers={"Authorization": f"Bearer {self.cfg.stt_key}"},
                timeout=aiohttp.ClientTimeout(total=180),
            )
        form = aiohttp.FormData()
        form.add_field("file", data, filename=filename, content_type=mime)
        form.add_field("model", self.cfg.stt_model)
        if hints:
            for code in self.cfg.stt_languages:
                form.add_field("languages[]", code)
            for word in self.cfg.stt_keywords:
                form.add_field("keywords[]", word)
        async with self._session.post(self.cfg.stt_base_url + "/audio/transcriptions", data=form) as resp:
            try:
                body = await resp.json(content_type=None)
            except Exception:
                body = {}
            return resp.status, body

    async def transcribe(self, data: bytes, filename: str, mime: str) -> str:
        hints = bool(self.cfg.stt_languages or self.cfg.stt_keywords)
        status, body = await self._post(data, filename, mime, hints)
        if status == 400 and hints:
            # сервіс не прийняв підказки мови/слів (інша модель чи провайдер) — пробуємо без них
            status, body = await self._post(data, filename, mime, False)
        if status >= 400:
            error = (body or {}).get("error") if isinstance(body, dict) else None
            message = error.get("message") if isinstance(error, dict) else None
            raise SpeechError(message or f"HTTP {status}")
        return str((body or {}).get("text") or "").strip()


# --------------------------------------------------------------------------- #
# Логіка бота
# --------------------------------------------------------------------------- #

HELP = (
    "Я читаю робочі чати, куди ви мене додали, і збираю з них задачі для Миколи та Арії.\n\n"
    "/tasks — зібрати задачі з нових повідомлень зараз\n"
    "/drafts — показати чернетки ще раз\n"
    "/chats — чати, які я читаю\n"
    "/cancel — скасувати редагування\n\n"
    "Кожну чернетку можна змінити, перепризначити, поставити дедлайн або видалити. "
    "В Asana задачі потрапляють тільки після кнопки «Перенести в Asana»."
)


class App:
    def __init__(self, cfg: Config, db: DB, bot: Bot, asana: AsanaClient, claude: Any = None,
                 stt: Optional[SpeechToText] = None):
        self.cfg = cfg
        self.db = db
        self.bot = bot
        self.asana = asana
        self.claude = claude
        self.stt = stt
        self.pending: set[asyncio.Task] = set()   # розшифровки, які ще тривають
        if not cfg.owner_id:   # власника не задано в налаштуваннях — беремо того, хто вже зареєструвався
            saved = db.get("owner_id") or ""
            cfg.owner_id = int(saved) if saved.isdigit() else 0
        self.lock = asyncio.Lock()

    def today(self) -> date:
        return datetime.now(self.cfg.tz).date()

    # --- надсилання власнику ---
    async def say(self, text: str, reply_markup: Optional[InlineKeyboardMarkup] = None) -> Optional[Message]:
        if not self.cfg.owner_id:
            return None
        try:
            return await self.bot.send_message(self.cfg.owner_id, text, reply_markup=reply_markup)
        except TelegramAPIError as exc:
            log.warning("Не можу написати власнику (він натиснув /start у боті?): %s", exc)
            return None

    # --- збереження повідомлень із груп ---
    def store(self, m: Message) -> None:
        if not self.cfg.owner_id:
            return
        if m.from_user and m.from_user.is_bot and not m.sender_chat:
            return
        text = describe_message(m)
        if not text:
            return
        title = m.chat.title or str(m.chat.id)
        self.db.upsert_chat(m.chat.id, title, 1)
        reply_to = m.reply_to_message.message_id if m.reply_to_message else None
        self.db.save_message(
            m.chat.id, title, m.message_id, m.from_user.id if m.from_user else None,
            sender_name(m), text, reply_to, int(m.date.timestamp()),
        )

    def store_edit(self, m: Message) -> None:
        if m.voice or m.video_note:
            return   # текст голосового — це розшифровка, редагування підпису її не замінює
        text = describe_message(m)
        if text:
            self.db.update_message_text(m.chat.id, m.message_id, text)

    async def transcribe_message(self, m: Message) -> None:
        """Голосове чи «кружечок» уже збережено з позначкою; тут замінюємо її на текст."""
        media = m.voice or m.video_note
        if not media or not self.stt or not self.stt.enabled or not self.cfg.owner_id:
            return
        if m.from_user and m.from_user.is_bot and not m.sender_chat:
            return
        kind = "голосове" if m.voice else "відеоповідомлення"
        prefix = "[переслано] " if m.forward_origin else ""
        caption = f" | підпис: {m.caption.strip()}" if m.caption else ""

        def save(body: str) -> None:
            self.db.update_message_text(m.chat.id, m.message_id, f"{prefix}{body}{caption}"[:MAX_TRANSCRIPT_CHARS])

        duration = media.duration or 0
        if duration > self.cfg.stt_max_seconds or (media.file_size or 0) > TELEGRAM_DOWNLOAD_LIMIT:
            save(f"[{kind}, {max(1, round(duration / 60))} хв — задовге, не розшифровано]")
            return
        task = asyncio.current_task()
        if task:
            self.pending.add(task)
        try:
            buffer = await self.bot.download(media.file_id)
            data = buffer.read() if buffer else b""
            if not data:
                raise SpeechError("порожній файл")
            name, mime = ("voice.ogg", "audio/ogg") if m.voice else ("note.mp4", "video/mp4")
            text = await self.stt.transcribe(data, name, mime)
            save(f"[{kind}] {text}" if text else f"[{kind} без слів]")
        except Exception as exc:
            log.warning("Не вдалося розшифрувати %s у чаті %s: %s", kind, m.chat.title, exc)
            save(f"[{kind}, не вдалося розшифрувати]")
        finally:
            if task:
                self.pending.discard(task)

    # --- Claude ---
    async def extract(self, chat_title: str, context: list[Any], rows: list[Any],
                      known: list[str]) -> list[Any]:
        response = await self.claude.messages.create(
            model=self.cfg.model,
            max_tokens=4096,
            system=system_prompt(self.cfg),
            tools=[tool_schema(self.cfg)],
            tool_choice={"type": "tool", "name": "save_tasks"},
            messages=[{
                "role": "user",
                "content": user_prompt(self.cfg, chat_title, context, rows, known, self.today()),
            }],
        )
        for block in response.content:
            if getattr(block, "type", "") == "tool_use" and getattr(block, "name", "") == "save_tasks":
                return list((block.input or {}).get("tasks") or [])
        return []

    # --- картки чернеток ---
    def card_text(self, t: Any) -> str:
        person = self.cfg.people[t["assignee"]].label if t["assignee"] in self.cfg.people else t["assignee"]
        icon = "🗓" if t["kind"] == "meeting" else "📌"
        if t["status"] == "deleted":
            return f"🗑 <s>{esc(t['title'])}</s>"
        if t["status"] == "sent":
            title = f"<a href=\"{html.escape(t['asana_url'])}\">{esc(t['title'])}</a>" if t["asana_url"] else esc(t["title"])
            return f"✅ В Asana: {title}\n👤 {esc(person)} · ⏰ {format_due(t['due_on'])}"
        lines = [f"{icon} <b>{esc(t['title'])}</b>", f"👤 {esc(person)} · ⏰ {format_due(t['due_on'])}"]
        if t["notes"]:
            lines.append(f"<i>{esc(t['notes'])}</i>")
        source = f"💬 {esc(t['chat_title'])}"
        link = message_link(t["chat_id"], t["source_message_id"])
        if link:
            source += f" · <a href=\"{link}\">повідомлення</a>"
        lines.append(source)
        return "\n".join(lines)

    def card_keyboard(self, t: Any) -> Optional[InlineKeyboardMarkup]:
        tid = t["id"]
        if t["status"] == "deleted":
            return InlineKeyboardMarkup(inline_keyboard=[[
                InlineKeyboardButton(text="↩️ Повернути", callback_data=f"r:{tid}")]])
        if t["status"] != "draft":
            return None
        keys = list(self.cfg.people)
        nxt = keys[(keys.index(t["assignee"]) + 1) % len(keys)] if t["assignee"] in keys else keys[0]
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="✏️ Змінити текст", callback_data=f"e:{tid}"),
             InlineKeyboardButton(text="🗑 Видалити", callback_data=f"d:{tid}")],
            [InlineKeyboardButton(text=f"👤 → {self.cfg.people[nxt].label}", callback_data=f"a:{tid}"),
             InlineKeyboardButton(text="⏰ Дедлайн", callback_data=f"u:{tid}")],
        ])

    async def send_card(self, task_id: int) -> None:
        t = self.db.task(task_id)
        if not t:
            return
        msg = await self.say(self.card_text(t), self.card_keyboard(t))
        if msg:
            self.db.update_task(task_id, card_message_id=msg.message_id)

    async def refresh_card(self, task_id: int) -> None:
        t = self.db.task(task_id)
        if not t or not t["card_message_id"]:
            return
        try:
            await self.bot.edit_message_text(
                text=self.card_text(t), chat_id=self.cfg.owner_id,
                message_id=t["card_message_id"], reply_markup=self.card_keyboard(t),
            )
        except TelegramBadRequest as exc:
            if "not modified" not in str(exc).lower():
                log.warning("Не вдалося оновити картку %s: %s", task_id, exc)

    # --- підсумкове повідомлення з кнопкою переносу ---
    async def _summary(self) -> tuple[str, Optional[InlineKeyboardMarkup]]:
        count = len(self.db.drafts())
        if not count:
            return "Чернеток немає.", None
        try:
            project = await self.asana.current_project(self.today())
            target = f"проєкт «{esc(project['name'])}»"
        except Exception as exc:
            target = f"Asana (проєкт не визначено: {esc(exc)})"
        text = (f"Чернеток: <b>{count}</b> → {target}\n"
                "Приберіть зайве, поправте текст, а тоді переносьте.")
        keyboard = InlineKeyboardMarkup(inline_keyboard=[[
            InlineKeyboardButton(text=f"✅ Перенести в Asana ({count})", callback_data="go")]])
        return text, keyboard

    async def _drop_summary(self) -> None:
        old = self.db.get("summary_mid")
        if old:
            try:
                await self.bot.delete_message(self.cfg.owner_id, int(old))
            except TelegramAPIError:
                pass
            self.db.set("summary_mid", None)

    async def send_summary(self) -> None:
        await self._drop_summary()
        text, keyboard = await self._summary()
        msg = await self.say(text, keyboard)
        if msg and keyboard:
            self.db.set("summary_mid", str(msg.message_id))

    async def refresh_summary(self) -> None:
        mid = self.db.get("summary_mid")
        if not mid:
            return
        text, keyboard = await self._summary()
        try:
            await self.bot.edit_message_text(
                text=text, chat_id=self.cfg.owner_id, message_id=int(mid), reply_markup=keyboard)
        except TelegramBadRequest as exc:
            if "not modified" not in str(exc).lower():
                log.warning("Не вдалося оновити підсумок: %s", exc)

    # --- збір задач ---
    async def run_digest(self, manual: bool) -> None:
        if self.lock.locked():
            if manual:
                await self.say("Уже збираю задачі, зачекайте хвилину.")
            return
        async with self.lock:
            if self.pending:   # дочекатися голосових, які ще розшифровуються
                await asyncio.wait(set(self.pending), timeout=180)
            rows = self.db.unprocessed()
            if not rows:
                if manual:
                    await self.say("Нових повідомлень у чатах немає.")
                return
            by_chat: dict[int, list[Any]] = {}
            for row in rows:
                by_chat.setdefault(row["chat_id"], []).append(row)

            new_ids: list[int] = []
            errors: list[str] = []
            read = 0
            for chat_id, chat_rows in by_chat.items():
                title = chat_rows[-1]["chat_title"] or str(chat_id)
                for chunk in split_chunks(chat_rows):
                    known = self.db.known_titles(int(time.time()) - KNOWN_TITLES_DAYS * 86400)
                    context = self.db.context_before(chat_id, chunk[0]["id"], CONTEXT_MESSAGES)
                    try:
                        raw = await self.extract(title, context, chunk, known)
                    except Exception as exc:
                        log.exception("Claude не відповів для чату %s", title)
                        errors.append(f"«{esc(title)}»: {esc(exc)}")
                        break   # повідомлення лишаються необробленими до наступного разу
                    valid_ids = {r["message_id"] for r in chunk}
                    for t in clean_tasks(raw, self.cfg.people, valid_ids, known):
                        new_ids.append(self.db.add_task(chat_id=chat_id, chat_title=title, **t))
                    self.db.mark_processed([r["id"] for r in chunk])
                    read += len(chunk)

            self.db.purge_messages(int(time.time()) - self.cfg.retention_days * 86400)

            if new_ids:
                await self.say(f"Переглянув повідомлень: {read}. Знайшов задач: <b>{len(new_ids)}</b>.")
                for task_id in new_ids:
                    await self.send_card(task_id)
                    await asyncio.sleep(0.3)
                await self.send_summary()
            elif manual and not errors:
                await self.say(f"Переглянув повідомлень: {read}. Нових задач для Миколи чи Арії не знайшов.")
            if errors:
                await self.say("Не вдалося обробити частину чатів, спробую наступного разу:\n" + "\n".join(errors))

    # --- перенос в Asana ---
    async def transfer(self) -> None:
        async with self.lock:
            drafts = self.db.drafts()
            if not drafts:
                await self.say("Чернеток немає.")
                return
            try:
                # перед переносом беремо свіжий список проєктів: раптом уже створили новий тиждень
                project = await self.asana.current_project(self.today(), fresh=True)
                sections = await self.asana.sections(project["gid"])
            except Exception as exc:
                await self.say(f"Asana не відповіла, нічого не перенесено: {esc(exc)}")
                return

            done = 0
            failed: list[str] = []
            for t in drafts:
                person = self.cfg.people.get(t["assignee"])
                notes = t["notes"] or ""
                source = f"З Telegram: чат «{t['chat_title']}»"
                link = message_link(t["chat_id"], t["source_message_id"])
                if link:
                    source += f" {link}"
                notes = f"{notes}\n\n{source}".strip()
                try:
                    created = await self.asana.create_task(
                        project_gid=project["gid"], name=t["title"], notes=notes, due_on=t["due_on"],
                        assignee_gid=person.asana_gid if person and self.cfg.set_assignee else None,
                        section_gid=pick_section(sections, person, t["kind"]) if person else None,
                    )
                except Exception as exc:
                    failed.append(f"• {esc(t['title'])}: {esc(exc)}")
                    continue
                self.db.update_task(t["id"], status="sent", asana_gid=created.get("gid"),
                                    asana_url=created.get("permalink_url"))
                await self.refresh_card(t["id"])
                done += 1

            await self._drop_summary()
            name = esc(project["name"])
            url = project.get("permalink_url")
            target = f"<a href=\"{html.escape(url)}\">{name}</a>" if url else f"«{name}»"
            await self.say(f"✅ Перенесено в Asana: <b>{done}</b> → {target}")
            if failed:
                await self.say("Не перенеслися (лишилися в чернетках):\n" + "\n".join(failed))
                await self.send_summary()

    async def show_drafts(self) -> None:
        drafts = self.db.drafts()
        if not drafts:
            await self.say("Чернеток немає.")
            return
        for t in drafts:
            await self.send_card(t["id"])
            await asyncio.sleep(0.3)
        await self.send_summary()

    # --- розклад ---
    async def scheduler(self) -> None:
        while True:
            now = datetime.now(self.cfg.tz)
            nxt = next_run(now, self.cfg.digest_times)
            if nxt is None:
                return
            await asyncio.sleep(max(1.0, (nxt - now).total_seconds()))
            try:
                await self.run_digest(manual=False)
            except Exception:
                log.exception("Збій планового збору задач")


def build_router(app: App) -> Router:
    router = Router()
    cfg, db = app.cfg, app.db

    def is_owner(user: Any) -> bool:
        return bool(user) and bool(cfg.owner_id) and user.id == cfg.owner_id

    def not_owner(m: Message) -> bool:
        return not is_owner(m.from_user)

    # --- бота додали в чат або прибрали з нього ---
    @router.my_chat_member()
    async def membership(event: ChatMemberUpdated) -> None:
        chat = event.chat
        if chat.type not in GROUP_TYPES:
            return
        title = chat.title or str(chat.id)
        status = event.new_chat_member.status
        if status in ("member", "administrator", "restricted"):
            # виходимо лише тоді, коли мене щойно додав хтось сторонній;
            # зміна моїх прав іншим адміном у вже підключеному чаті — не привід виходити
            fresh = event.old_chat_member.status in ("left", "kicked")
            if fresh and not is_owner(event.from_user):
                try:
                    await app.bot.leave_chat(chat.id)
                except TelegramAPIError:
                    pass
                await app.say(f"Мене спробували додати в чат «{esc(title)}». Я вийшов: додавати мене можете тільки ви.")
                return
            was_new = not any(c["chat_id"] == chat.id and c["active"] for c in db.chats())
            db.upsert_chat(chat.id, title, 1)
            if was_new:
                note = f"Читаю чат «{esc(title)}»."
                me = await app.bot.get_me()
                if not me.can_read_all_group_messages and status != "administrator":
                    note += ("\n\n⚠️ У мене ввімкнений privacy mode, тому я бачу тут лише команди. "
                             "Вимкніть його в @BotFather (/setprivacy → Disable) і додайте мене в чат заново, "
                             "або зробіть мене адміністратором чату.")
                await app.say(note)
        elif status in ("left", "kicked"):
            was_active = any(c["chat_id"] == chat.id and c["active"] for c in db.chats())
            db.set_chat_active(chat.id, 0)
            if was_active:   # про чати, з яких я вийшов сам, уже повідомлено вище
                await app.say(f"Мене прибрали з чату «{esc(title)}». Більше його не читаю.")

    # --- повідомлення в групах: тільки зберігаємо ---
    @router.message(F.chat.type.in_(GROUP_TYPES))
    async def group_message(m: Message) -> None:
        if m.migrate_to_chat_id:   # групу перетворили на супергрупу: у неї тепер новий id
            db.set_chat_active(m.chat.id, 0)
            return
        app.store(m)
        if m.voice or m.video_note:
            await app.transcribe_message(m)

    @router.edited_message(F.chat.type.in_(GROUP_TYPES))
    async def group_edit(m: Message) -> None:
        app.store_edit(m)

    # --- приватний чат: сторонні ---
    @router.message(F.chat.type == "private", not_owner)
    async def stranger(m: Message) -> None:
        uid = m.from_user.id if m.from_user else 0
        if cfg.owner_id or not uid:
            await m.answer("Це приватний робочий бот.")
            return
        if not (m.text or "").strip().startswith("/start"):
            await m.answer("Напишіть /start, щоб стати власником цього бота.")
            return
        # власника ще немає: ним стає перший, хто написав /start
        cfg.owner_id = uid
        db.set("owner_id", str(uid))
        log.info("Власником бота став користувач %s", uid)
        await m.answer("Готово, тепер ви власник цього бота: списки задач приходитимуть сюди.\n\n"
                       "Наступний крок: додайте мене в робочу групу як звичайного учасника.\n\n" + HELP)

    # --- приватний чат: власник ---
    @router.message(F.chat.type == "private", Command("start", "help"))
    async def cmd_help(m: Message) -> None:
        await m.answer(HELP)

    @router.message(F.chat.type == "private", Command("tasks"))
    async def cmd_tasks(m: Message) -> None:
        await m.answer("Читаю чати…")
        await app.run_digest(manual=True)

    @router.message(F.chat.type == "private", Command("drafts"))
    async def cmd_drafts(m: Message) -> None:
        await app.show_drafts()

    @router.message(F.chat.type == "private", Command("chats"))
    async def cmd_chats(m: Message) -> None:
        active = [c for c in db.chats() if c["active"]]
        if not active:
            await m.answer("Мене ще не додали в жоден чат.")
            return
        await m.answer("Читаю чати:\n" + "\n".join(f"• {esc(c['title'])}" for c in active))

    @router.message(F.chat.type == "private", Command("cancel"))
    async def cmd_cancel(m: Message) -> None:
        db.set("await", None)
        await m.answer("Скасовано.")

    @router.message(F.chat.type == "private", F.text)
    async def owner_text(m: Message) -> None:
        state = db.get("await")
        if not state:
            await m.answer("Не зрозумів. /tasks — зібрати задачі, /drafts — показати чернетки.")
            return
        mode, _, raw_id = state.partition(":")
        task = db.task(int(raw_id)) if raw_id.isdigit() else None
        if not task or task["status"] != "draft":
            db.set("await", None)
            await m.answer("Цієї чернетки вже немає.")
            return
        text = (m.text or "").strip()
        if mode == "title":
            first, _, rest = text.partition("\n")
            first = re.sub(r"\s+", " ", first).strip()
            if not first:
                await m.answer("Порожній текст. Надішліть назву задачі або /cancel.")
                return
            fields: dict[str, Any] = {"title": first[:200]}
            if rest.strip():
                fields["notes"] = rest.strip()[:1500]
            db.update_task(task["id"], **fields)
        elif mode == "due":
            try:
                db.update_task(task["id"], due_on=parse_due(text, app.today()))
            except DueParseError:
                await m.answer("Не розібрав дату. Приклади: 18.12, 18.12.2026, завтра, пт. «-» — прибрати дедлайн.")
                return
        db.set("await", None)
        await app.refresh_card(task["id"])
        await m.answer("Оновив.")

    # --- кнопки ---
    @router.callback_query()
    async def buttons(cq: CallbackQuery) -> None:
        if not is_owner(cq.from_user):
            await cq.answer("Це приватний робочий бот.", show_alert=True)
            return
        data = cq.data or ""
        if data == "go":
            await cq.answer("Переношу…")
            await app.transfer()
            return
        action, _, raw_id = data.partition(":")
        task = db.task(int(raw_id)) if raw_id.isdigit() else None
        if not task:
            await cq.answer("Цієї чернетки вже немає.")
            return
        tid = task["id"]
        if action == "r" and task["status"] == "deleted":
            db.update_task(tid, status="draft")
            await cq.answer("Повернув")
        elif task["status"] != "draft":
            await cq.answer("Ця задача вже не чернетка.")
            return
        elif action == "d":
            db.update_task(tid, status="deleted")
            if db.get("await", "").endswith(f":{tid}"):
                db.set("await", None)
            await cq.answer("Видалив")
        elif action == "a":
            keys = list(cfg.people)
            nxt = keys[(keys.index(task["assignee"]) + 1) % len(keys)] if task["assignee"] in keys else keys[0]
            db.update_task(tid, assignee=nxt)
            await cq.answer(f"Виконавець: {cfg.people[nxt].label}")
        elif action == "e":
            db.set("await", f"title:{tid}")
            await cq.answer()
            await app.say(f"Надішліть новий текст для «{esc(task['title'])}».\n"
                          "Перший рядок — назва, далі за бажанням опис. /cancel — скасувати.")
            return
        elif action == "u":
            db.set("await", f"due:{tid}")
            await cq.answer()
            await app.say(f"Надішліть дедлайн для «{esc(task['title'])}»: 18.12, завтра, пт. «-» — прибрати.")
            return
        else:
            await cq.answer()
            return
        await app.refresh_card(tid)
        await app.refresh_summary()

    return router


# --------------------------------------------------------------------------- #
# Запуск
# --------------------------------------------------------------------------- #

async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_config()
    from anthropic import AsyncAnthropic

    bot = Bot(cfg.bot_token, default=DefaultBotProperties(parse_mode=ParseMode.HTML, link_preview_is_disabled=True))
    app = App(cfg, DB(cfg.db_path), bot, AsanaClient(cfg), AsyncAnthropic(api_key=cfg.anthropic_key),
              SpeechToText(cfg))
    dp = Dispatcher()
    dp.include_router(build_router(app))

    me = await bot.get_me()
    log.info("Бот @%s запущено. Розклад: %s. Проєкт Asana: «%s дд/мм».",
             me.username, ", ".join(f"{h:02d}:{m:02d}" for h, m in cfg.digest_times) or "вимкнено",
             cfg.project_prefix)
    log.info("Розшифровка голосових: %s.", f"увімкнено ({cfg.stt_model})" if cfg.stt_key else "вимкнено (немає STT_API_KEY)")
    if not cfg.owner_id:
        log.warning("Власника ще немає: ним стане перший, хто напише боту /start.")
    if not me.can_read_all_group_messages:
        log.warning("Privacy mode увімкнено: у групах бот бачить лише команди. Вимкніть у @BotFather.")

    schedule = asyncio.create_task(app.scheduler())
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        schedule.cancel()
        await app.asana.close()
        await app.stt.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
