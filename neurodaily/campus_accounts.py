"""Password verification and persistent identities for standalone campus installations."""

import asyncio
import argparse
from collections import OrderedDict
from contextlib import closing, contextmanager
from dataclasses import dataclass
from hashlib import scrypt, sha256
from hmac import compare_digest
import os
from pathlib import Path
import re
import secrets
import sqlite3
from time import monotonic, time

from starlette.concurrency import run_in_threadpool


USERNAME = re.compile(r"[a-z0-9][a-z0-9_.-]{2,31}")
PASSWORD_MIN = 12
PASSWORD_MAX = 128
_SALT_SIZE = 16
_HASH_SIZE = 32
_TOKEN = re.compile(r"[A-Za-z0-9_-]{43}")
SESSION_SECONDS = 8 * 3600
RESET_SECONDS = 15 * 60


class AuthenticationBusy(RuntimeError):
    pass


class AuthGate:
    """Bound hashing work while letting independent accounts wait for a slot."""

    def __init__(self, workers: int, capacity: int):
        self.slots = asyncio.Semaphore(workers)
        self.capacity = capacity
        self.pending = 0
        self.attempts: OrderedDict[str, tuple[float, int]] = OrderedDict()

    async def check(self, operation, identity: str, *arguments):
        now = monotonic()
        first, count = self.attempts.get(identity, (now, 0))
        if first + 60 <= now:
            first, count = now, 0
        if count >= 6 or self.pending >= self.capacity:
            raise AuthenticationBusy
        self.attempts[identity] = first, count + 1
        self.attempts.move_to_end(identity)
        if len(self.attempts) > 4096:
            self.attempts.popitem(last=False)
        self.pending += 1
        try:
            try:
                await asyncio.wait_for(self.slots.acquire(), timeout=90)
            except asyncio.TimeoutError as exc:
                raise AuthenticationBusy from exc
            try:
                result = await run_in_threadpool(operation, identity, *arguments)
            finally:
                self.slots.release()
        finally:
            self.pending -= 1
        if result:
            self.attempts.pop(identity, None)
        return result


def _password_hash(password: str, salt: bytes) -> bytes:
    return scrypt(password.encode(), salt=salt, n=2**17, r=8, p=1,
                  maxmem=160 * 1024**2, dklen=_HASH_SIZE)


def _digest(token: str) -> bytes | None:
    return sha256(token.encode("ascii")).digest() if _TOKEN.fullmatch(token) else None


@dataclass(frozen=True)
class VerifiedAccount:
    workspace: str
    salt: bytes


class Accounts:
    def __init__(self, directory: Path):
        self.path = directory / "accounts.sqlite3"
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(fd)
        if os.name != "nt" and self.path.stat().st_mode & 0o077:
            raise ValueError("账户数据库需要仅限服务账号访问（chmod 600）")
        with self._connect() as db:
            db.executescript("""CREATE TABLE IF NOT EXISTS accounts (
                username TEXT PRIMARY KEY,
                workspace TEXT NOT NULL UNIQUE,
                salt BLOB NOT NULL,
                password_hash BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sessions (
                digest BLOB PRIMARY KEY,
                scope TEXT NOT NULL,
                workspace TEXT NOT NULL,
                expires REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS campus_session_workspace ON sessions(workspace);
            CREATE INDEX IF NOT EXISTS campus_session_expiry ON sessions(expires);
            CREATE TABLE IF NOT EXISTS password_resets (
                workspace TEXT PRIMARY KEY,
                digest BLOB NOT NULL,
                expires REAL NOT NULL
            );""")

    @contextmanager
    def _connect(self):
        with closing(sqlite3.connect(self.path)) as db, db:
            yield db

    def register(self, username: str, password: str) -> VerifiedAccount | None:
        workspace = "local-" + secrets.token_hex(16)
        salt = secrets.token_bytes(_SALT_SIZE)
        digest = _password_hash(password, salt)
        with self._connect() as db:
            created = db.execute(
                "INSERT INTO accounts VALUES (?, ?, ?, ?) ON CONFLICT(username) DO NOTHING",
                (username, workspace, salt, digest),
            ).rowcount
        return VerifiedAccount(workspace, salt) if created else None

    def authenticate(self, username: str, password: str) -> VerifiedAccount | None:
        with self._connect() as db:
            row = db.execute("SELECT workspace, salt, password_hash FROM accounts WHERE username = ?",
                             (username,)).fetchone()
        workspace, salt, digest = row or (None, bytes(_SALT_SIZE), bytes(_HASH_SIZE))
        verified = compare_digest(_password_hash(password, salt), digest)
        return VerifiedAccount(workspace, salt) if workspace and verified else None

    def issue_session(self, scope: str, workspace: str, previous: str, salt: bytes | None = None) -> str | None:
        token = secrets.token_urlsafe(32)
        now = time()
        with self._connect() as db:
            db.execute("DELETE FROM sessions WHERE expires <= ?", (now,))
            if salt is not None and not db.execute(
                "SELECT 1 FROM accounts WHERE workspace = ? AND salt = ?", (workspace, salt),
            ).fetchone():
                return None
            if digest := _digest(previous):
                db.execute("DELETE FROM sessions WHERE digest = ? AND scope = ?", (digest, scope))
            if db.execute("SELECT COUNT(*) FROM sessions").fetchone()[0] >= 4096:
                raise AuthenticationBusy
            db.execute("INSERT INTO sessions VALUES (?, ?, ?, ?)", (_digest(token), scope, workspace,
                                                                   now + SESSION_SECONDS))
        return token

    def session_workspace(self, scope: str, token: str) -> str | None:
        if not (digest := _digest(token)):
            return None
        with self._connect() as db:
            row = db.execute("SELECT workspace FROM sessions WHERE digest = ? AND scope = ? AND expires > ?",
                             (digest, scope, time())).fetchone()
        return row[0] if row else None

    def revoke_session(self, scope: str, token: str) -> None:
        if digest := _digest(token):
            with self._connect() as db:
                db.execute("DELETE FROM sessions WHERE digest = ? AND scope = ?", (digest, scope))

    @staticmethod
    def _set_password(db, workspace: str, salt: bytes, digest: bytes) -> None:
        db.execute("UPDATE accounts SET salt = ?, password_hash = ? WHERE workspace = ?", (salt, digest, workspace))
        db.execute("DELETE FROM sessions WHERE workspace = ?", (workspace,))
        db.execute("DELETE FROM password_resets WHERE workspace = ?", (workspace,))

    def change_password(self, workspace: str, current: str, replacement: str) -> bool:
        with self._connect() as db:
            row = db.execute("SELECT salt, password_hash FROM accounts WHERE workspace = ?", (workspace,)).fetchone()
        if not row or not compare_digest(_password_hash(current, row[0]), row[1]):
            return False
        salt = secrets.token_bytes(_SALT_SIZE)
        digest = _password_hash(replacement, salt)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM accounts WHERE workspace = ? AND salt = ?",
                              (workspace, row[0])).fetchone():
                return False
            self._set_password(db, workspace, salt, digest)
        return True

    def issue_reset_code(self, username: str) -> str:
        token = secrets.token_urlsafe(32)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT workspace FROM accounts WHERE username = ?", (username,)).fetchone()
            if not row:
                raise ValueError("找不到校园版账号")
            db.execute("INSERT INTO password_resets VALUES (?, ?, ?) ON CONFLICT(workspace) DO UPDATE "
                       "SET digest = excluded.digest, expires = excluded.expires",
                       (row[0], _digest(token), time() + RESET_SECONDS))
        return token

    def reset_password(self, username: str, code: str, replacement: str) -> bool:
        if not (digest := _digest(code)):
            return False
        with self._connect() as db:
            row = db.execute("SELECT accounts.workspace FROM accounts JOIN password_resets USING (workspace) "
                             "WHERE username = ? AND digest = ? AND expires > ?",
                             (username, digest, time())).fetchone()
        if not row:
            return False
        salt = secrets.token_bytes(_SALT_SIZE)
        password_hash = _password_hash(replacement, salt)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM password_resets WHERE workspace = ? AND digest = ? AND expires > ?",
                              (row[0], digest, time())).fetchone():
                return False
            self._set_password(db, row[0], salt, password_hash)
        return True


def main():
    parser = argparse.ArgumentParser(description="为校园版本地账号签发一次性密码重置码")
    parser.add_argument("--data-dir", required=True, type=Path)
    parser.add_argument("username")
    args = parser.parse_args()
    directory = args.data_dir.expanduser().resolve()
    username = args.username.strip().lower()
    if not USERNAME.fullmatch(username):
        parser.error("用户名格式无效")
    if not (directory / "accounts.sqlite3").is_file() or directory.stat().st_mode & 0o077:
        parser.error("指定目录必须是现有的私有校园版数据目录")
    try:
        print(Accounts(directory).issue_reset_code(username))
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
