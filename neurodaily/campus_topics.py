"""Restore topic landscapes in existing campus reports using saved report records."""

from collections import Counter
from contextlib import suppress
import argparse
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

from .digest import DigestResult
from .models import Item
from .render import _place_topic_map, _stdlib_loader
from .topic_map import available, build_topics
from .workspace_state import account_output


_MAP_DATA = re.compile(r'<script\b[^>]*\bid="nd-research-data"[^>]*>(.*?)</script>', re.S)
_LANGUAGE = re.compile(r'<html\b[^>]*\blang=["\'](zh|en|ru)\b', re.I)
_TOPIC_STATUS = re.compile(r'<section id="topic-map" data-topic-status="[^"]*"[^>]*>.*?</section>', re.S)


def restore_topic_map(path: Path) -> str:
    """Return the operation status and write a new report only if records support a map."""
    if path.is_symlink() or not path.is_file():
        return "missing"
    before = path.stat()
    html = path.read_text(encoding="utf-8")
    if 'id="nd-topic-data"' in html:
        return "present"
    saved = _MAP_DATA.search(html)
    if not saved:
        return "no_records"
    records = json.loads(saved[1]).get("records", {})
    items = [
        Item(title=str(row["title"]), url=str(row.get("url") or ""), summary=str(row.get("summary") or ""),
             source=str(row.get("source") or ""), kind=str(row.get("kind") or "paper"),
             date=str(row.get("date") or ""), extra={"record_ids": [key], "journal": row.get("journal") or ""})
        for key, row in records.items() if isinstance(row, dict) and row.get("title")
    ]
    with account_output(path.parent):
        topics = build_topics(DigestResult(items, {}, [], ""))
    if not topics:
        return "insufficient"
    language = _LANGUAGE.search(html)
    original = _TOPIC_STATUS.sub("", html, count=1)
    rendered = _place_topic_map(original, _stdlib_loader(), topics, language[1].lower() if language else "zh")
    if 'id="nd-topic-data"' not in rendered:
        return "unrendered"
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="utf-8") as stream:
            temporary = Path(stream.name)
            stream.write(rendered)
        current = path.stat()
        if path.is_symlink() or (current.st_ino, current.st_size, current.st_mtime_ns) != (
            before.st_ino, before.st_size, before.st_mtime_ns,
        ):
            return "changed"
        os.replace(temporary, path)
        return "restored"
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def main() -> int:
    from .campus import REPORT_NAME, WORKSPACE_NAME, _settings

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    args = parser.parse_args()
    if not available():
        parser.error("Install neurodaily[topics] before restoring topic landscapes.")
    counts = Counter()
    for workspace in args.data_dir.iterdir():
        if not WORKSPACE_NAME.fullmatch(workspace.name) or workspace.is_symlink() or not workspace.is_dir():
            continue
        output = workspace / "output"
        if output.is_symlink() or not output.is_dir():
            continue
        try:
            if ((_settings(workspace).configuration or {}).get("output", {}).get("topic_map") is False):
                continue
        except (OSError, ValueError):
            continue
        in_progress = None
        with suppress(OSError, ValueError, TypeError, AttributeError):
            status = json.loads((workspace / "run-status.json").read_bytes())
            if status.get("status") in {"running", "queued"}:
                in_progress = status.get("filename")
        for filename in output.glob("neurodaily_campus_*.html"):
            if (filename.name != in_progress and REPORT_NAME.fullmatch(filename.name)
                    and not filename.name.endswith("-demo.html")):
                with suppress(OSError, ValueError, TypeError, AttributeError):
                    counts[restore_topic_map(filename)] += 1
    print(json.dumps(counts, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
