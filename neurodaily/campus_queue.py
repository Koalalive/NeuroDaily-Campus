"""Durable campus admission and daily completion on the single campus server."""

from contextlib import closing, contextmanager
import os
import json
from pathlib import Path
import sqlite3

from .campus_schedule import DailyRun


class SearchQueue:
    def __init__(self, directory: Path):
        self.path = directory / "campus-search.sqlite3"
        descriptor = os.open(self.path, os.O_CREAT | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0), 0o600)
        os.close(descriptor)
        if self.path.stat().st_mode & 0o077:
            raise ValueError("Campus search queue must be private (chmod 600)")
        with self.connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    workspace TEXT UNIQUE NOT NULL,
                    filename TEXT NOT NULL,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS daily_runs (
                    workspace TEXT PRIMARY KEY,
                    payload TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS run_history (
                    workspace TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (workspace, filename)
                );
                CREATE TABLE IF NOT EXISTS run_attempts (
                    workspace TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    finished_at TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    PRIMARY KEY (workspace, filename, attempt)
                );
                CREATE INDEX IF NOT EXISTS run_attempts_recent ON run_attempts(workspace, finished_at DESC);
            """)

    @contextmanager
    def connect(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute("PRAGMA synchronous=FULL")
            yield db

    def jobs(self):
        with self.connect() as db:
            return db.execute("SELECT workspace, filename, payload FROM jobs ORDER BY sequence").fetchall()

    def daily(self, workspace: str) -> DailyRun | None:
        with self.connect() as db:
            row = db.execute("SELECT payload FROM daily_runs WHERE workspace=?", (workspace,)).fetchone()
        return DailyRun.model_validate_json(row[0]) if row else None

    def enqueue(self, workspace: str, filename: str, payload: str, daily: DailyRun | None):
        with self.connect() as db:
            db.execute("INSERT INTO jobs(workspace, filename, payload) VALUES (?, ?, ?)", (workspace, filename, payload))
            self.save_daily(db, workspace, daily)

    def finish(self, workspace: str, filename: str, daily: DailyRun | None = None, outcome: dict | None = None):
        with self.connect() as db:
            removed = db.execute("DELETE FROM jobs WHERE workspace=? AND filename=?", (workspace, filename)).rowcount
            if removed:
                self.save_daily(db, workspace, daily)
                if outcome:
                    attempt = outcome["attempt"]
                    if attempt > 1:
                        previous = db.execute(
                            "SELECT finished_at, payload FROM run_history WHERE workspace=? AND filename=?",
                            (workspace, filename),
                        ).fetchone()
                        if previous:
                            prior = {**json.loads(previous[1]), "attempt": attempt - 1}
                            db.execute("INSERT OR IGNORE INTO run_attempts VALUES (?, ?, ?, ?, ?)",
                                       (workspace, filename, attempt - 1, previous[0], json.dumps(prior)))
                    payload = json.dumps(outcome)
                    db.execute("INSERT INTO run_attempts VALUES (?, ?, ?, ?, ?)",
                               (workspace, filename, attempt, outcome["finished_at"], payload))
                    db.execute("""INSERT INTO run_history VALUES (?, ?, ?, ?)
                                  ON CONFLICT(workspace, filename) DO UPDATE SET
                                      finished_at=excluded.finished_at, payload=excluded.payload""",
                               (workspace, filename, outcome["finished_at"], payload))

    def history(self, workspace: str):
        with self.connect() as db:
            rows = db.execute("""
                SELECT payload, finished_at FROM run_attempts WHERE workspace=?
                UNION ALL
                SELECT payload, finished_at FROM run_history AS summary WHERE workspace=?
                AND NOT EXISTS (
                    SELECT 1 FROM run_attempts AS attempt
                    WHERE attempt.workspace=summary.workspace AND attempt.filename=summary.filename
                    AND attempt.finished_at >= summary.finished_at
                )
                ORDER BY finished_at DESC LIMIT 50
            """, (workspace, workspace)).fetchall()
        return [json.loads(row[0]) for row in rows]

    def outcome(self, workspace: str, filename: str):
        with self.connect() as db:
            row = db.execute("SELECT payload FROM run_history WHERE workspace=? AND filename=?",
                             (workspace, filename)).fetchone()
        return json.loads(row[0]) if row else None

    @staticmethod
    def save_daily(db, workspace: str, daily: DailyRun | None):
        if daily:
            db.execute(
                """INSERT INTO daily_runs VALUES (?, ?)
                   ON CONFLICT(workspace) DO UPDATE SET payload=excluded.payload""",
                (workspace, daily.model_dump_json()),
            )
