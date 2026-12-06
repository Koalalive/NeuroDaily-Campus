"""Revocable, read-only report invitations for the campus service."""

from contextlib import closing
from hashlib import sha256
import os
from pathlib import Path
import re
from secrets import token_urlsafe
import sqlite3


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

    def active(self, workspace: str) -> bool:
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute("SELECT 1 FROM report_invites WHERE workspace=?", (workspace,)).fetchone() is not None

    def rotate(self, workspace: str) -> str:
        code = token_urlsafe(18)
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""INSERT INTO report_invites VALUES (?, ?)
                ON CONFLICT(workspace) DO UPDATE SET digest=excluded.digest""", (workspace, invite_digest(code)))
        return code

    def revoke(self, workspace: str) -> None:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("DELETE FROM report_invites WHERE workspace=?", (workspace,))

    def lookup(self, digest: str) -> str | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT workspace FROM report_invites WHERE digest=?", (digest,)).fetchone()
        return row[0] if row else None
