"""Password verification and persistent identities for standalone campus installations."""

import asyncio
from collections import OrderedDict
from contextlib import closing
from hashlib import scrypt
from hmac import compare_digest
import os
from pathlib import Path
import re
import secrets
import sqlite3
from time import monotonic

from starlette.concurrency import run_in_threadpool


USERNAME = re.compile(r"[a-z0-9][a-z0-9_.-]{2,31}")
PASSWORD_MIN = 12
PASSWORD_MAX = 128
_SALT_SIZE = 16
_HASH_SIZE = 32


class AuthenticationBusy(RuntimeError):
    pass


class AuthGate:
    """Bound hashing work while letting independent accounts wait for a slot."""

    def __init__(self, workers: int, capacity: int):
        self.slots = asyncio.Semaphore(workers)
        self.capacity = capacity
        self.pending = 0
        self.attempts: OrderedDict[str, tuple[float, int]] = OrderedDict()

    async def check(self, operation, username: str, password: str) -> str | None:
        now = monotonic()
        first, count = self.attempts.get(username, (now, 0))
        if first + 60 <= now:
            first, count = now, 0
        if count >= 6 or self.pending >= self.capacity:
            raise AuthenticationBusy
        self.attempts[username] = first, count + 1
        self.attempts.move_to_end(username)
        if len(self.attempts) > 4096:
            self.attempts.popitem(last=False)
        self.pending += 1
        try:
            try:
                await asyncio.wait_for(self.slots.acquire(), timeout=90)
            except asyncio.TimeoutError as exc:
                raise AuthenticationBusy from exc
            try:
                workspace = await run_in_threadpool(operation, username, password)
            finally:
                self.slots.release()
        finally:
            self.pending -= 1
        if workspace:
            self.attempts.pop(username, None)
        return workspace


def _password_hash(password: str, salt: bytes) -> bytes:
    return scrypt(password.encode(), salt=salt, n=2**17, r=8, p=1,
                  maxmem=160 * 1024**2, dklen=_HASH_SIZE)


class Accounts:
    def __init__(self, directory: Path):
        self.path = directory / "accounts.sqlite3"
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(fd)
        if os.name != "nt" and self.path.stat().st_mode & 0o077:
            raise ValueError("账户数据库需要仅限服务账号访问（chmod 600）")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS accounts (
                username TEXT PRIMARY KEY,
                workspace TEXT NOT NULL UNIQUE,
                salt BLOB NOT NULL,
                password_hash BLOB NOT NULL
            )""")

    def register(self, username: str, password: str) -> str | None:
        workspace = "local-" + secrets.token_hex(16)
        salt = secrets.token_bytes(_SALT_SIZE)
        digest = _password_hash(password, salt)
        with closing(sqlite3.connect(self.path)) as db, db:
            created = db.execute(
                "INSERT INTO accounts VALUES (?, ?, ?, ?) ON CONFLICT(username) DO NOTHING",
                (username, workspace, salt, digest),
            ).rowcount
        return workspace if created else None

    def authenticate(self, username: str, password: str) -> str | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT workspace, salt, password_hash FROM accounts WHERE username = ?",
                             (username,)).fetchone()
        workspace, salt, digest = row or (None, bytes(_SALT_SIZE), bytes(_HASH_SIZE))
        verified = compare_digest(_password_hash(password, salt), digest)
        return workspace if verified else None
