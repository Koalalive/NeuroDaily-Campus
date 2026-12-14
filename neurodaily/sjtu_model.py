"""The server-managed SJTU model and its cross-process request queue."""

import asyncio
from contextlib import asynccontextmanager, closing, contextmanager
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
import logging
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import socket
import time

import httpx

from .security import read_private_text


KEY_FILE_ENV = "NEURODAILY_SJTU_API_KEY_FILE"
BROKER_ENV = "NEURODAILY_SJTU_BROKER_SOCKET"
PROXY_ENV = "NEURODAILY_SJTU_PROXY"
PROXY_BASE_URL = "http://127.0.0.1:18091/v1"
PROXY_WAIT_SECONDS = 90.0
REPORT_DEADLINE_ENV = "NEURODAILY_CAMPUS_REPORT_DEADLINE"
PROXY_MAX_UPSTREAM_SECONDS = 120
PROXY_TIMEOUT_HEADER = "X-NeuroDaily-Model-Timeout"
QUEUE_KEY_HEADER = "X-NeuroDaily-Queue-Key"
QUEUE_OWNER_HEADER = "X-NeuroDaily-Queue-Owner"
QUEUE_LANE_HEADER = "X-NeuroDaily-Queue-Lane"
QUEUE_REQUEST_HEADER = "X-NeuroDaily-Queue-Request"
QUEUE_CREDENTIAL = "neurodaily-model-queue"
QUEUE_OWNER_ENV = "NEURODAILY_MODEL_QUEUE_OWNER"
QUEUE_LANE_ENV = "NEURODAILY_MODEL_QUEUE_LANE"
DAILY_RESERVED = 6
INTERACTIVE_LIMIT = 4
_ACCOUNT = re.compile(r"(?:local-[0-9a-f]{32}|[0-9a-f]{64})")
_REQUEST = re.compile(r"[0-9a-f]{32}")
_identity = ContextVar("model_queue_identity", default=("", "interactive"))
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
CREATE TABLE IF NOT EXISTS queue_identity (
    ticket INTEGER PRIMARY KEY,
    owner TEXT NOT NULL,
    lane TEXT NOT NULL,
    tag TEXT NOT NULL
);
"""


class AccountQueueLimit(httpx.PoolTimeout):
    def __init__(self, retry_after: int):
        super().__init__("Account model quota exceeded")
        self.retry_after = retry_after


def key_path() -> Path | None:
    path = os.environ.get(KEY_FILE_ENV)
    return Path(path).expanduser().absolute() if path else None


def broker_path() -> str | None:
    return os.environ.get(BROKER_ENV) or None


def configured() -> bool:
    return bool(proxy_enabled() or key_path() or broker_path())


def proxy_enabled() -> bool:
    return os.environ.get(PROXY_ENV) == "1"


def proxy_timeout(timeout: int) -> float:
    return PROXY_WAIT_SECONDS + min(timeout, PROXY_MAX_UPSTREAM_SECONDS) + 10


def retry_after_seconds(value: str | None, now: float) -> float | None:
    if not value:
        return None
    try:
        return int(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            return date.timestamp() - now
        except (ValueError, TypeError, OverflowError, OSError):
            return None


def queue_credential() -> str:
    directory = os.environ.get("CREDENTIALS_DIRECTORY")
    return credential(Path(directory) / QUEUE_CREDENTIAL) if directory else ""


@contextmanager
def model_identity(owner: str, lane: str = "interactive"):
    token = _identity.set((owner, lane))
    try:
        yield
    finally:
        _identity.reset(token)


def proxy_headers(timeout: int, *, owner: str | None = None, tag: str = "") -> dict[str, str]:
    headers = {PROXY_TIMEOUT_HEADER: str(timeout)}
    if key := queue_credential():
        headers[QUEUE_KEY_HEADER] = key
    current_owner, lane = _identity.get()
    if not current_owner:
        current_owner = os.environ.get(QUEUE_OWNER_ENV, "")
        lane = os.environ.get(QUEUE_LANE_ENV, "interactive")
    owner = owner if owner is not None else current_owner
    if owner:
        headers.update({QUEUE_OWNER_HEADER: owner, QUEUE_LANE_HEADER: lane})
    if tag:
        headers[QUEUE_REQUEST_HEADER] = tag
    return headers


def valid_queue_identity(owner: str, lane: str, tag: str = "") -> bool:
    return ((bool(_ACCOUNT.fullmatch(owner)) or not owner and lane == "interactive" and not tag)
            and lane in {"interactive", "daily"} and (not tag or bool(_REQUEST.fullmatch(tag))))


def proxy_status() -> dict:
    url = PROXY_BASE_URL.removesuffix("/v1") + "/health"
    try:
        with httpx.Client(trust_env=False, timeout=2) as client:
            response = client.get(url)
            response.raise_for_status()
            return response.json()
    except (httpx.HTTPError, ValueError):
        return {"provider": "SJTU", "model": MODEL, "limit": REQUEST_LIMIT, "available": False}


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
    retry_after = reply.get("retry_after")
    headers = {"Retry-After": retry_after} if isinstance(retry_after, str) and retry_after else None
    return httpx.Response(reply["status"], json=reply["body"], headers=headers, request=request)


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

    def _enqueue(self, owner="", lane="interactive", tag="") -> int:
        with self._connection(write=True) as db:
            now = time.time()
            db.execute("DELETE FROM waiting WHERE valid_until <= ?", (now,))
            if owner and db.execute(
                "SELECT 1 FROM waiting JOIN queue_identity ON ticket=id WHERE owner=? AND lane=?",
                (owner, lane),
            ).fetchone():
                raise AccountQueueLimit(3)
            self._account_budget(db, owner, lane, now)
            if db.execute("SELECT COUNT(*) FROM waiting").fetchone()[0] >= MAX_QUEUE_SIZE:
                raise httpx.PoolTimeout("交大模型请求队列已满，请稍后重试")
            ticket = db.execute("INSERT INTO waiting (valid_until) VALUES (?)", (now + LEASE_SECONDS,)).lastrowid
            if owner:
                db.execute("INSERT INTO queue_identity VALUES (?, ?, ?, ?)", (ticket, owner, lane, tag))
            return ticket

    @staticmethod
    def _account_budget(db, owner, lane, now):
        if owner and lane == "interactive":
            count, oldest = db.execute(
                "SELECT COUNT(*), MIN(at) FROM started JOIN queue_identity ON ticket=id "
                "WHERE owner=? AND lane=? AND at>?", (owner, lane, now - WINDOW_SECONDS),
            ).fetchone()
            if count >= INTERACTIVE_LIMIT:
                raise AccountQueueLimit(max(1, math.ceil(oldest + WINDOW_SECONDS - now)))

    @staticmethod
    def _order(db, now):
        pending = db.execute(
            "SELECT id, COALESCE(owner, ''), COALESCE(lane, 'interactive') "
            "FROM waiting LEFT JOIN queue_identity ON ticket=id WHERE valid_until>?", (now,),
        ).fetchall()
        served = dict(db.execute(
            "SELECT COALESCE(owner, ''), MAX(at) FROM started LEFT JOIN queue_identity ON ticket=id "
            "WHERE at>? GROUP BY COALESCE(owner, '')", (now - WINDOW_SECONDS,),
        ).fetchall())
        clock = datetime.fromtimestamp(now, timezone(timedelta(hours=8)))
        reserve = 0
        if clock.hour == 8 and clock.minute < 15:
            admitted = db.execute(
                "SELECT COUNT(*) FROM started JOIN queue_identity ON ticket=id WHERE lane='daily' AND at>?",
                (now - WINDOW_SECONDS,),
            ).fetchone()[0]
            reserve = max(0, DAILY_RESERVED - admitted)
        ordered = sorted(pending, key=lambda row: (served.get(row[1], 0), row[0]))
        priority = [row for row in ordered if row[2] == "daily"][:reserve]
        selected = {row[0] for row in priority}
        return [row[0] for row in (*priority, *(row for row in ordered if row[0] not in selected))]

    def _take(self, ticket: int, timeout: int) -> bool | None:
        with self._connection(write=True) as db:
            now = time.time()
            db.execute("DELETE FROM waiting WHERE valid_until <= ?", (now,))
            if not db.execute("UPDATE waiting SET valid_until = ? WHERE id = ?",
                              (now + LEASE_SECONDS, ticket)).rowcount:
                return None
            if self._order(db, now)[0] != ticket:
                return False
            if db.execute("SELECT 1 FROM cooldown WHERE until > ?", (now,)).fetchone():
                return False
            cutoff = now - WINDOW_SECONDS
            db.execute("DELETE FROM started WHERE at <= ? AND active_until <= ?", (cutoff, now))
            db.execute("DELETE FROM queue_identity WHERE ticket NOT IN (SELECT id FROM waiting UNION ALL SELECT id FROM started)")
            if db.execute("SELECT COUNT(*) FROM started WHERE at > ?", (cutoff,)).fetchone()[0] >= REQUEST_LIMIT:
                return False
            if identity := db.execute("SELECT owner, lane FROM queue_identity WHERE ticket=?", (ticket,)).fetchone():
                self._account_budget(db, *identity, now)
            db.execute("DELETE FROM waiting WHERE id = ?", (ticket,))
            db.execute("INSERT INTO started VALUES (?, ?, ?)", (ticket, now, now + timeout + LEASE_SECONDS))
            return True

    @contextmanager
    def turn(self, timeout: int):
        end = time.monotonic() + MAX_WAIT_SECONDS
        ticket = self._enqueue()
        try:
            while time.monotonic() < end:
                result = self._take(ticket, timeout)
                if result:
                    yield
                    return
                if result is None:
                    ticket = self._enqueue()
                time.sleep(POLL_SECONDS)
            raise httpx.PoolTimeout("等待交大模型请求配额超时")
        finally:
            self._release(ticket)

    @asynccontextmanager
    async def proxy_turn(self, timeout: int, deadline: float, disconnected, *, owner="", lane="interactive", tag=""):
        async def enqueue():
            task = asyncio.create_task(asyncio.to_thread(self._enqueue, owner, lane, tag))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                result = await asyncio.gather(task, return_exceptions=True)
                if type(result[0]) is int:
                    await asyncio.to_thread(self._release, result[0])
                raise

        ticket = await enqueue()
        try:
            while time.monotonic() < deadline:
                if await disconnected():
                    raise ConnectionAbortedError("Model client disconnected while waiting")
                result = await asyncio.to_thread(self._take, ticket, timeout)
                if result:
                    yield
                    return
                if result is None:
                    ticket = await enqueue()
                await asyncio.sleep(min(POLL_SECONDS, max(0, deadline - time.monotonic())))
            raise httpx.PoolTimeout("等待交大模型请求配额超时")
        finally:
            await asyncio.shield(asyncio.to_thread(self._release, ticket))

    def _release(self, ticket: int):
        try:
            with self._connection(write=True) as db:
                # Admission can finish in the SQLite thread as the waiter is cancelled.
                db.execute("UPDATE started SET active_until = 0 WHERE id = ?", (ticket,))
                db.execute("DELETE FROM waiting WHERE id = ?", (ticket,))
                db.execute("DELETE FROM queue_identity WHERE ticket=? AND NOT EXISTS "
                           "(SELECT 1 FROM started WHERE id=?)", (ticket, ticket))
        except sqlite3.Error:
            LOG.warning("Could not clear a campus model queue lease")

    def position(self, owner: str, tag: str) -> int | None:
        now = time.time()
        with self._connection() as db:
            ticket = db.execute(
                "SELECT ticket FROM queue_identity JOIN waiting ON id=ticket "
                "WHERE owner=? AND tag=? AND valid_until>?", (owner, tag, now),
            ).fetchone()
            if ticket:
                order = self._order(db, now)
                return order.index(ticket[0]) + 1 if ticket[0] in order else None
        return None

    def defer(self, retry_after: str | None) -> float:
        now = time.time()
        seconds = retry_after_seconds(retry_after, now)
        delay = min(3600, max(1, WINDOW_SECONDS if seconds is None else seconds))
        until = now + delay
        with self._connection(write=True) as db:
            db.execute("INSERT INTO cooldown VALUES (1, ?) ON CONFLICT(id) DO UPDATE "
                       "SET until = MAX(cooldown.until, excluded.until)", (until,))
        return delay

    def status(self) -> dict:
        now = time.time()
        with self._connection() as db:
            waiting = db.execute("SELECT COUNT(*) FROM waiting WHERE valid_until > ?", (now,)).fetchone()[0]
            used, active = db.execute(
                "SELECT COUNT(CASE WHEN at > ? THEN 1 END), COUNT(CASE WHEN active_until > ? THEN 1 END) FROM started",
                (now - WINDOW_SECONDS, now),
            ).fetchone()
            cooldown = db.execute("SELECT until FROM cooldown WHERE until > ?", (now,)).fetchone()
            oldest = db.execute("SELECT MIN(at) FROM started WHERE at > ?", (now - WINDOW_SECONDS,)).fetchone()[0]
        next_slot = oldest + WINDOW_SECONDS - now if oldest is not None and used >= REQUEST_LIMIT else 0
        retry_after = math.ceil(max(0, next_slot, cooldown[0] - now if cooldown else 0))
        return {"provider": "SJTU", "model": MODEL, "limit": REQUEST_LIMIT, "waiting": waiting,
                "used": used, "active": active, "cooling_down": cooldown is not None, "retry_after": retry_after}
