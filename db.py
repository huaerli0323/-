"""SQLite 持久化：会话、消息、工具日志与诊断报告。"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime
from pathlib import Path

import settings

DATA_DIR = settings.DATA_DIR
DB_PATH = Path(os.environ.get("DB_PATH") or (DATA_DIR / "device_doctor.db"))


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _connect() -> sqlite3.Connection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with _connect() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS conversations (
            id TEXT PRIMARY KEY, title TEXT, created_at TEXT, updated_at TEXT)""")
        conn.execute("""CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, conv_id TEXT, role TEXT, content TEXT,
            logs_json TEXT, created_at TEXT)""")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_messages_conv ON messages(conv_id, id)")
        conn.execute("""CREATE TABLE IF NOT EXISTS reports (
            id TEXT PRIMARY KEY, title TEXT, markdown TEXT, created_at TEXT)""")


def new_conversation(conv_id: str, title: str = "新对话") -> dict:
    now = _now()
    with _connect() as conn:
        conn.execute("INSERT INTO conversations VALUES (?,?,?,?)", (conv_id, title, now, now))
    return get_conversation(conv_id)


def list_conversations() -> list[dict]:
    with _connect() as conn:
        rows = conn.execute("SELECT id, title, created_at, updated_at FROM conversations ORDER BY updated_at DESC, rowid DESC LIMIT 60").fetchall()
    return [dict(row) for row in rows]


def get_conversation(conv_id: str) -> dict | None:
    with _connect() as conn:
        conv = conn.execute("SELECT * FROM conversations WHERE id=?", (conv_id,)).fetchone()
        rows = conn.execute("SELECT * FROM messages WHERE conv_id=? ORDER BY id", (conv_id,)).fetchall()
    if not conv:
        return None
    messages = []
    for row in rows:
        try:
            logs = json.loads(row["logs_json"]) if row["logs_json"] else []
        except ValueError:
            logs = []
        messages.append({"role": row["role"], "content": row["content"], "logs": logs, "created_at": row["created_at"]})
    return {**dict(conv), "messages": messages}


def add_message(conv_id: str, role: str, content: str, logs: list | None = None) -> None:
    now = _now()
    with _connect() as conn:
        conn.execute("INSERT INTO messages (conv_id, role, content, logs_json, created_at) VALUES (?,?,?,?,?)",
                     (conv_id, role, content, json.dumps(logs or [], ensure_ascii=False, default=str), now))
        conn.execute("UPDATE conversations SET updated_at=? WHERE id=?", (now, conv_id))
        if role == "user":
            count = conn.execute("SELECT COUNT(*) FROM messages WHERE conv_id=? AND role='user'", (conv_id,)).fetchone()[0]
            if count == 1:
                title = " ".join((content or "").split())[:24] or "新对话"
                conn.execute("UPDATE conversations SET title=? WHERE id=?", (title, conv_id))


def delete_conversation(conv_id: str) -> None:
    with _connect() as conn:
        conn.execute("DELETE FROM messages WHERE conv_id=?", (conv_id,))
        conn.execute("DELETE FROM conversations WHERE id=?", (conv_id,))


def save_report(report_id: str, markdown: str, title: str = "低空设备异常诊断报告") -> None:
    with _connect() as conn:
        conn.execute("INSERT OR REPLACE INTO reports VALUES (?,?,?,?)",
                     (report_id, title, markdown, _now()))


def get_report(report_id: str) -> dict | None:
    with _connect() as conn:
        row = conn.execute("SELECT * FROM reports WHERE id=?", (report_id,)).fetchone()
    return dict(row) if row else None


def list_reports(limit: int = 20) -> list[dict]:
    with _connect() as conn:
        rows = conn.execute("SELECT id, title, created_at FROM reports ORDER BY rowid DESC LIMIT ?", (limit,)).fetchall()
    return [dict(row) for row in rows]
