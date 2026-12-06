"""The server-managed SJTU model and its cross-process request queue."""

from contextlib import closing, contextmanager
from datetime import timezone
from email.utils import parsedate_to_datetime
import logging
import json
import os
from pathlib import Path
import sqlite3
import socket
import time

import httpx

from .security import read_private_text


KEY_FILE_ENV = "NEURODAILY_SJTU_API_KEY_FILE"
BROKER_ENV = "NEURODAILY_SJTU_BROKER_SOCKET"
BASE_URL = "https://models.sjtu.edu.cn/api/v1"
MODEL = "deepseek-chat"
REQUEST_LIMIT = 20
WINDOW_SECONDS = 60.0
MAX_WAIT_SECONDS = 180.0
POLL_SECONDS = 0.25
LEASE_SECONDS = 10.0
MAX_QUEUE_SIZE = 120
MAX_BROKER_INPUT = 512 * 1024
MAX_BROKER_OUTPUT = 8 * 1024 * 1024
LOG = logging.getLogger(__name__)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS waiting (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    valid_until REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS started (
    id INTEGER PRIMARY KEY,
    at REAL NOT NULL,
    active_until REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cooldown (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    until REAL NOT NULL
);
"""


def key_path() -> Path | None:
    path = os.environ.get(KEY_FILE_ENV)
    return Path(path).expanduser().absolute() if path else None


def broker_path() -> str | None:
    return os.environ.get(BROKER_ENV) or None


def configured() -> bool:
    return bool(key_path() or broker_path())


def credential(path: Path) -> str:
    try:
        return read_private_text(str(path)).strip()
    except (OSError, ValueError):
        return ""


def request_with_quota(path: Path, timeout: int, send):
    key = credential(path)
    if not key:
        raise ValueError("交大模型密钥文件不可读或内容为空")
    queue = RequestQueue.for_key(path)
    for attempt in range(2):
        with queue.turn(timeout):
            try:
                return send(key)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 429:
                    raise
                queue.defer(exc.response.headers.get("Retry-After"))
                if attempt:
                    raise


def broker_request(path: str, payload: dict, timeout: int) -> httpx.Response:
    request = httpx.Request("POST", BASE_URL + "/chat/completions")
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(5)
            connection.connect(path)
            connection.settimeout(2 * (MAX_WAIT_SECONDS + timeout) + 15)
            data = json.dumps({"payload": payload, "timeout": timeout}).encode()
            connection.sendall(data + b"\n")
            with connection.makefile("rb") as stream:
                response = stream.readline(MAX_BROKER_OUTPUT + 1)
            if len(response) > MAX_BROKER_OUTPUT:
                raise ValueError("Invalid model broker response")
            reply = json.loads(response)
    except (OSError, ValueError) as exc:
        raise httpx.RequestError("Campus model broker unavailable", request=request) from exc
    return httpx.Response(reply["status"], json=reply["body"], request=request)


class RequestQueue:
    def __init__(self, path: Path):
        self.path = path
        flags = os.O_CREAT | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
        os.close(os.open(path, flags, 0o600))
        with self._connection() as db:
            db.executescript(_SCHEMA)

    @classmethod
    def for_key(cls, path: Path):
        return cls(path.with_name("sjtu-model-queue.sqlite3"))

    @contextmanager
    def _connection(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            if write:
                db.execute("BEGIN IMMEDIATE")
            yield db

    def _enqueue(self) -> int:
        with self._connection(write=True) as db:
            now = time.time()
            db.execute("DELETE FROM waiting WHERE valid_until <= ?", (now,))
            if db.execute("SELECT COUNT(*) FROM waiting").fetchone()[0] >= MAX_QUEUE_SIZE:
                raise httpx.PoolTimeout("交大模型请求队列已满，请稍后重试")
            return db.execute("INSERT INTO waiting (valid_until) VALUES (?)", (now + LEASE_SECONDS,)).lastrowid

    def _take(self, ticket: int, timeout: int) -> bool | None:
        with self._connection(write=True) as db:
            now = time.time()
            db.execute("DELETE FROM waiting WHERE valid_until <= ?", (now,))
            if not db.execute("UPDATE waiting SET valid_until = ? WHERE id = ?",
                              (now + LEASE_SECONDS, ticket)).rowcount:
                return None
            if db.execute("SELECT MIN(id) FROM waiting").fetchone()[0] != ticket:
                return False
            if db.execute("SELECT 1 FROM cooldown WHERE until > ?", (now,)).fetchone():
                return False
            cutoff = now - WINDOW_SECONDS
            db.execute("DELETE FROM started WHERE at <= ? AND active_until <= ?", (cutoff, now))
            if db.execute("SELECT COUNT(*) FROM started WHERE at > ?", (cutoff,)).fetchone()[0] >= REQUEST_LIMIT:
                return False
            db.execute("DELETE FROM waiting WHERE id = ?", (ticket,))
            db.execute("INSERT INTO started VALUES (?, ?, ?)", (ticket, now, now + timeout + LEASE_SECONDS))
            return True

    @contextmanager
    def turn(self, timeout: int):
        end = time.monotonic() + MAX_WAIT_SECONDS
        ticket = self._enqueue()
        admitted = False
        try:
            while time.monotonic() < end:
                result = self._take(ticket, timeout)
                if result:
                    admitted = True
                    yield
                    return
                if result is None:
                    ticket = self._enqueue()
                time.sleep(POLL_SECONDS)
            raise httpx.PoolTimeout("等待交大模型请求配额超时")
        finally:
            try:
                with self._connection(write=True) as db:
                    if admitted:
                        db.execute("UPDATE started SET active_until = 0 WHERE id = ?", (ticket,))
                    else:
                        db.execute("DELETE FROM waiting WHERE id = ?", (ticket,))
            except sqlite3.Error:
                LOG.warning("Could not clear a campus model queue lease")

    def defer(self, retry_after: str | None) -> None:
        now = time.time()
        try:
            seconds = int(retry_after or "")
        except ValueError:
            try:
                date = parsedate_to_datetime(retry_after or "")
                if date.tzinfo is None:
                    date = date.replace(tzinfo=timezone.utc)
                seconds = date.timestamp() - now
            except (ValueError, TypeError, OverflowError):
                seconds = WINDOW_SECONDS
        until = now + min(3600, max(1, seconds))
        with self._connection(write=True) as db:
            db.execute("INSERT INTO cooldown VALUES (1, ?) ON CONFLICT(id) DO UPDATE "
                       "SET until = MAX(cooldown.until, excluded.until)", (until,))

    def status(self) -> dict:
        now = time.time()
        with self._connection() as db:
            waiting = db.execute("SELECT COUNT(*) FROM waiting WHERE valid_until > ?", (now,)).fetchone()[0]
            used, active = db.execute(
                "SELECT COUNT(CASE WHEN at > ? THEN 1 END), COUNT(CASE WHEN active_until > ? THEN 1 END) FROM started",
                (now - WINDOW_SECONDS, now),
            ).fetchone()
            delayed = bool(db.execute("SELECT 1 FROM cooldown WHERE until > ?", (now,)).fetchone())
        return {"provider": "SJTU", "model": MODEL, "limit": REQUEST_LIMIT, "waiting": waiting,
                "used": used, "active": active, "cooling_down": delayed}
