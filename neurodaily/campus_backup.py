"""Create an encrypted campus data snapshot or restore it to a new directory."""

import argparse
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
import re
from shutil import copyfileobj
import sqlite3
import stat
import subprocess
import tarfile
from tempfile import TemporaryDirectory


_NAME = re.compile(r"campus-\d{8}T\d{6}Z\.cms")
_SQLITE = {".db", ".sqlite", ".sqlite3"}
_DATA = {*_SQLITE, ".json", ".html", ".jsonl", ".md", ".txt", ".bib"}


def _sqlite_check(database):
    if database.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
        raise ValueError("A snapshot database did not pass the integrity check")


def _remove_ephemeral_credentials(database):
    tables = {row[0] for row in database.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
    database.execute("PRAGMA secure_delete=ON")
    with database:
        if "sessions" in tables:
            database.execute("DELETE FROM sessions")
        if "password_resets" in tables:
            database.execute("DELETE FROM password_resets")


def _snapshot(data: Path, destination: Path):
    for folder, directories, files in os.walk(data):
        source = Path(folder)
        directories[:] = [
            name for name in directories if not name.startswith((".", "worker-"))
            and name not in {"cache", "secrets", "__pycache__"} and not (source / name).is_symlink()
        ]
        target = destination / source.relative_to(data)
        target.mkdir(exist_ok=True, parents=True, mode=0o700)
        for name in files:
            original = source / name
            if name.startswith(".") or original.suffix not in _DATA or original.is_symlink():
                continue
            copied = target / name
            try:
                if original.suffix in _SQLITE:
                    with (closing(sqlite3.connect(original.as_uri() + "?mode=ro", uri=True)) as online,
                          closing(sqlite3.connect(copied)) as offline):
                        online.backup(offline)
                        if source == data and name == "accounts.sqlite3":
                            _remove_ephemeral_credentials(offline)
                        _sqlite_check(offline)
                    copied.chmod(0o600)
                else:
                    descriptor = os.open(original, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | os.O_NONBLOCK)
                    with os.fdopen(descriptor, "rb") as stream:
                        if stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                            with copied.open("wb") as output:
                                copyfileobj(stream, output)
                            copied.chmod(0o600)
            except FileNotFoundError:
                # A transient file may be removed or replaced during an online backup.
                if original.suffix in _SQLITE:
                    raise


def backup(data: Path, output: Path, recipient: Path, keep: int):
    data = data.resolve(strict=True)
    output = output.resolve()
    if not data.is_dir() or output.is_relative_to(data) or keep < 1:
        raise ValueError("Use an independent backup directory and keep at least one snapshot")
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    archive = output / f"campus-{now}.cms"
    with TemporaryDirectory(prefix=".campus-backup-", dir=output) as work:
        scratch = Path(work)
        _snapshot(data, scratch / "data")
        payload = scratch / "snapshot.tar"
        encrypted = scratch / "snapshot.cms"
        with tarfile.open(payload, "w") as bundle:
            bundle.add(scratch / "data", arcname="data")
        subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-gcm", "-outform", "DER",
                        "-in", str(payload), "-out", str(encrypted), str(recipient)], check=True)
        encrypted.chmod(0o640)
        # Link the completed file atomically without overwriting a backup.
        os.link(encrypted, archive)
    for old in sorted((file for file in output.iterdir() if _NAME.fullmatch(file.name)), reverse=True)[keep:]:
        old.unlink()
    return archive


def restore(archive: Path, target: Path, recipient: Path, identity: Path):
    target = target.absolute()
    if target.exists() or target.is_symlink():
        raise ValueError("Restore target must be a new directory")
    with TemporaryDirectory(prefix=".campus-restore-", dir=target.parent) as work:
        scratch = Path(work)
        payload = scratch / "snapshot.tar"
        subprocess.run(["openssl", "cms", "-decrypt", "-binary", "-inform", "DER", "-in", str(archive),
                        "-recip", str(recipient), "-inkey", str(identity), "-out", str(payload)], check=True)
        with tarfile.open(payload, "r") as bundle:
            entries = bundle.getmembers()
            for entry in entries:
                name = Path(entry.name)
                if (name.is_absolute() or not name.parts or name.parts[0] != "data" or ".." in name.parts
                        or not (entry.isfile() or entry.isdir())):
                    raise ValueError("Invalid snapshot archive member")
                entry.mode = 0o700 if entry.isdir() else 0o600
            bundle.extractall(scratch, members=entries, filter="data")
        data = scratch / "data"
        data.chmod(0o700)
        for folder, directories, files in os.walk(data):
            for name in directories:
                (Path(folder) / name).chmod(0o700)
            for name in files:
                file = Path(folder) / name
                file.chmod(0o600)
                if file.suffix in _SQLITE:
                    with closing(sqlite3.connect(file.as_uri() + "?mode=ro", uri=True)) as database:
                        _sqlite_check(database)
        target.mkdir(mode=0o700)
        data.rename(target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--data-dir", type=Path, required=True)
    create.add_argument("--output", type=Path, required=True)
    create.add_argument("--recipient", type=Path, required=True)
    create.add_argument("--keep", type=int, default=14)
    recover = commands.add_parser("restore")
    recover.add_argument("--archive", type=Path, required=True)
    recover.add_argument("--target", type=Path, required=True)
    recover.add_argument("--recipient", type=Path, required=True)
    recover.add_argument("--identity", type=Path, required=True)
    os.umask(0o077)
    args = parser.parse_args()
    if args.command == "create":
        print(backup(args.data_dir, args.output, args.recipient, args.keep).name)
    else:
        restore(args.archive, args.target, args.recipient, args.identity)
        print("Campus snapshot restored and SQLite checks passed.")


if __name__ == "__main__":
    main()
