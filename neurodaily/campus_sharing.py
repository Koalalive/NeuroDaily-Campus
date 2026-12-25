"""Revocable, read-only report invitations for the campus service."""

from base64 import urlsafe_b64encode
from contextlib import closing
from hashlib import sha256
import hmac
import json
import os
from pathlib import Path
import re
from secrets import token_bytes, token_urlsafe
import sqlite3
from tempfile import NamedTemporaryFile

from .security import read_private_text


_INVITE = re.compile(r"[A-Za-z0-9_-]{24}")


def invite_digest(code: str) -> str | None:
    return sha256(code.encode("ascii")).hexdigest() if _INVITE.fullmatch(code) else None


class ReportInvites:
    def __init__(self, directory: Path):
        self.path = directory / "report-invites.sqlite3"
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(fd)
        if self.path.stat().st_mode & 0o077:
            raise ValueError("日报共享数据库需要仅限服务账号访问（chmod 600）")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS report_invites (
                workspace TEXT PRIMARY KEY, digest TEXT UNIQUE NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS report_invite_details (
                workspace TEXT PRIMARY KEY, digest TEXT NOT NULL, salt TEXT NOT NULL, profile TEXT NOT NULL
            )""")
        key_file = directory / "campus-invite-secret.json"
        if not key_file.exists():
            temporary = None
            try:
                with NamedTemporaryFile(dir=directory, delete=False, mode="w", encoding="utf-8") as stream:
                    temporary = Path(stream.name)
                    json.dump({"key": token_bytes(32).hex()}, stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                try:
                    os.link(temporary, key_file)
                except FileExistsError:
                    pass
            finally:
                if temporary:
                    temporary.unlink(missing_ok=True)
        self.key = bytes.fromhex(json.loads(read_private_text(str(key_file)))["key"])
        if len(self.key) != 32:
            raise ValueError("Invalid campus invitation key")

    def current(self, workspace: str) -> tuple[str | None, str | None] | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("""
                SELECT report_invites.digest, salt, profile FROM report_invites
                LEFT JOIN report_invite_details USING (workspace, digest)
                WHERE workspace=?
            """, (workspace,)).fetchone()
        if not row:
            return None
        digest, salt, profile = row
        code = self._code(workspace, salt) if salt else None
        return code if code and hmac.compare_digest(invite_digest(code), digest) else None, profile

    def _code(self, workspace: str, salt: str) -> str:
        digest = hmac.digest(self.key, f"{workspace}:{salt}".encode(), "sha256")
        return urlsafe_b64encode(digest[:18]).decode("ascii")

    def rotate(self, workspace: str, profile: str) -> str:
        salt = token_urlsafe(18)
        code = self._code(workspace, salt)
        digest = invite_digest(code)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO report_invites VALUES (?, ?)
                ON CONFLICT(workspace) DO UPDATE SET digest=excluded.digest""", (workspace, digest))
            db.execute("""INSERT INTO report_invite_details VALUES (?, ?, ?, ?)
                ON CONFLICT(workspace) DO UPDATE SET
                    digest=excluded.digest, salt=excluded.salt, profile=excluded.profile""",
                       (workspace, digest, salt, profile))
        return code

    def revoke(self, workspace: str) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM report_invites WHERE workspace=?", (workspace,))
            db.execute("DELETE FROM report_invite_details WHERE workspace=?", (workspace,))

    def lookup(self, digest: str) -> tuple[str, str] | None:
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("""
                SELECT workspace, profile FROM report_invites
                JOIN report_invite_details USING (workspace, digest)
                WHERE digest=? AND trim(profile)<>''
            """, (digest,)).fetchone()
