#!/usr/bin/env python3
"""Fail on likely API keys without printing the secret value."""
from __future__ import annotations

import argparse
import os
import re
import subprocess
from pathlib import Path

PATTERNS = [
    re.compile(rb"\bsk-[A-Za-z0-9_-]{20,}\b"),
    re.compile(rb"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(rb"\bgh[pousr]_[A-Za-z0-9]{20,}\b"),
    re.compile(rb"\bgithub_pat_[A-Za-z0-9_]{30,}\b"),
    re.compile(rb"\bdckr_pat_[A-Za-z0-9_-]{15,}\b"),
    re.compile(rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(rb"(?i)(?:DEEPSEEK|OPENAI|ANTHROPIC|NEURODAILY_LLM)_API_KEY\s*[=:]\s*[^\s\"']{8,}"),
]
PRIVATE_DIRS = (Path("config/profiles"), Path("output"), Path("competition"), Path(".omo"), Path("campus-data"))
PRIVATE_FILES = {"config/email.json", "config/webhooks.json", "config/config.json",
                 "config/ai_summary.json", "config/ui.json"}


def git_paths(command: str, *args: str) -> list[Path]:
    raw = subprocess.check_output(["git", command, "-z", *args])
    return [Path(os.fsdecode(entry)) for entry in raw.split(b"\0") if entry]


def private_path(path: Path) -> bool:
    return (path.as_posix() in PRIVATE_FILES or any(root in path.parents for root in PRIVATE_DIRS)
            or path.name == ".env" or (path.name.startswith(".env.") and path.name != ".env.example")
            or path.name.endswith((".sqlite3", ".sqlite3-wal", ".sqlite3-shm")))


def check(paths: list[Path], *, staged: bool = False) -> list[str]:
    hits = []
    for path in paths:
        if staged and private_path(path):
            hits.append(f"{path} (private path)")
            continue
        if staged:
            # The worktree can differ from the index, including after a partial add.
            data = subprocess.check_output(["git", "cat-file", "blob", ":" + path.as_posix()])
        elif path.is_file() and not path.is_symlink():
            data = path.read_bytes()
        else:
            continue
        for number, line in enumerate(data.splitlines(), 1):
            if any(pattern.search(line) for pattern in PATTERNS):
                hits.append(f"{path}:{number}")
    return hits


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--staged", action="store_true", help="scan only staged files")
    parser.add_argument("paths", nargs="*", type=Path, help="scan the specified files")
    args = parser.parse_args()
    if args.staged:
        paths = git_paths("diff", "--cached", "--name-only", "--diff-filter=ACMT",
                          "--no-renames", "--", *(str(path) for path in args.paths))
    else:
        paths = args.paths or git_paths("ls-files")
    hits = check(paths, staged=args.staged)
    if hits:
        print("Potential secret detected in: " + ", ".join(hits))
        print("Remove and rotate the credential; do not print its value.")
        return 1
    print("No high-confidence secret patterns found.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
