"""Small, per-report progress documents shared with the campus UI."""

from collections import Counter
from datetime import datetime
from functools import lru_cache
from html import unescape
import json
import os
from pathlib import Path
import re
import sqlite3
from tempfile import NamedTemporaryFile


PROGRESS_LIMIT = 64 * 1024
EVIDENCE_LIMIT = 24 * 1024 * 1024
_SOURCE_STATES = {"pending", "running", "ok", "empty", "partial", "failed", "timeout", "limited"}
_REPORT_STATE = re.compile(rb'(<html\b[^>]*\bdata-campus-state=")(base|final|partial|ended)(")', re.I)
_STAGES = {"search", "first_report", "ai", "geolocation", "topics", "report", "index"}
SUMMARY_FAILURE_LABELS = {
    "model_rate_limited": "AI 摘要达到模型账号限额",
    "model_busy": "AI 摘要模型队列繁忙",
    "model_timeout": "AI 摘要模型响应超时",
    "model_error": "AI 摘要模型请求失败",
}
_PROFILE = re.compile(r'<meta name="nd-report-profile" content="([^"]{1,300})">')
_ACTIVITY = re.compile(r'<script type="application/json" id="nd-research-data">(.*?)</script>', re.S)
_TITLE = re.compile(r"<h3\b[^>]*>(.*?)</h3>", re.S)
_SECTIONS = {"paper": "papers", "news": "policy", "trial": "trials", "industry": "industry",
             "conference": "conferences"}


def report_state(report: Path) -> str | None:
    if report.is_symlink():
        return None
    try:
        with report.open("rb") as stream:
            match = _REPORT_STATE.search(stream.read(2048))
        return match[2].decode() if match else "legacy"
    except OSError:
        return None


def report_profile(report: Path) -> str | None:
    if report.is_symlink():
        return None
    try:
        info = report.stat()
        return _read_report_profile(report, (info.st_ino, info.st_mtime_ns, info.st_size))
    except (OSError, UnicodeError):
        return None


@lru_cache(maxsize=128)
def _read_report_profile(report: Path, revision: tuple[int, int, int]) -> str | None:
    with report.open(encoding="utf-8") as stream:
        # Translations and shared report styles can precede metadata in saved reports.
        head = stream.read(256 * 1024).split("</head>", 1)[0]
    match = _PROFILE.search(head)
    return unescape(match[1]) if match else None


def close_base_report(report: Path) -> None:
    if report_state(report) != "base":
        return
    temporary = None
    try:
        with report.open("rb") as source, NamedTemporaryFile(dir=report.parent, delete=False) as stream:
            from shutil import copyfileobj

            temporary = Path(stream.name)
            stream.write(_REPORT_STATE.sub(rb'\g<1>ended\g<3>', source.read(2048), count=1))
            copyfileobj(source, stream)
        temporary.replace(report)
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)


def progress_path(report: Path) -> Path:
    return report.with_suffix(".progress.json")


def evidence_path(report: Path) -> Path:
    return report.with_suffix(".evidence.json")


def save_evidence(report: Path, row: dict) -> None:
    _write_document(evidence_path(report), {**{key: row[key] for key in (
        "fingerprint", "profile", "started_at", "finished_at", "item_count", "source_counts", "snapshot",
    )}, "stage_seconds": row.get("stage_seconds") or {}})


def ingest_evidence(report: Path, profile: str, mode: str) -> bool:
    from . import history

    path = evidence_path(report)
    try:
        with path.open("rb") as stream:
            raw = stream.read(EVIDENCE_LIMIT + 1)
        if len(raw) > EVIDENCE_LIMIT:
            return False
        row = json.loads(raw)
        if row.get("profile") != profile or row["snapshot"].get("mode") != mode:
            return False
        history.import_campus_report(report.name, row)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, sqlite3.Error):
        return False
    path.unlink(missing_ok=True)
    return True


def recover_archive_evidence(report: Path, started_at: datetime, profile: str | None = None,
                             mode: str = "archive") -> bool:
    """Recover saved card evidence without inventing retrieval rules or source diagnostics."""
    from . import history
    from .report_pages import read_report

    profile = profile or report_profile(report)
    if not profile or report_state(report) not in {"legacy", "final", "partial"}:
        return False
    try:
        saved = read_report(report)
        if not (matched := _ACTIVITY.search(saved.html)):
            return False
        activity = json.loads(matched[1])
        by_section = {name: [] for name in _SECTIONS.values()}
        for identifier in activity["order"]:
            row = activity["records"][identifier]
            by_section[_SECTIONS[row["category"]]].append((identifier, row))
        records = []
        for section, cards in saved.sections.items():
            rows = by_section[section]
            if len(rows) != len(cards):
                return False
            for card, (identifier, row) in zip(cards, rows):
                body = saved.render_cards([card])
                title = _TITLE.search(body)
                if title is None or ' '.join(unescape(re.sub(r"<[^>]*>", "", title[1])).split()) != ' '.join(row["title"].split()):
                    return False
                records.append({**row, "ids": [identifier], "archive_feedback_key": card.key,
                                "details": {"summary": row.get("summary") or ""}})
        if not records or len(records) != len(activity["order"]):
            return False
        history.import_campus_report(report.name, {
            "fingerprint": "archive:" + report.name, "profile": profile, "started_at": started_at.isoformat(),
            "finished_at": started_at.isoformat(), "item_count": len(records),
            "source_counts": dict(Counter(row["source"] for row in records)),
            "snapshot": {"mode": mode, "reconstructed": True, "records": records, "sources": []},
        })
    except (OSError, TypeError, ValueError, KeyError, sqlite3.Error):
        return False
    return True


def _write_document(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False, mode="w", encoding="utf-8") as stream:
            temp = Path(stream.name)
            json.dump(data, stream, ensure_ascii=False)
        os.replace(temp, path)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)


def read_progress(report: Path) -> dict:
    try:
        with progress_path(report).open("rb") as stream:
            data = json.loads(stream.read(PROGRESS_LIMIT + 1))
        if not isinstance(data, dict):
            return {}
        cleaned = {}
        if data.get("phase") in ("search", "ai", "report"):
            cleaned["phase"] = data["phase"]
        stages = data.get("stages")
        if isinstance(stages, dict):
            cleaned["stages"] = {
                name: {**{"status": row["status"]},
                       **({"seconds": row["seconds"]} if type(row.get("seconds")) in (float, int) else {}),
                       **({"reason": row["reason"]} if name == "ai" and isinstance(row.get("reason"), str)
                          and row["reason"] in SUMMARY_FAILURE_LABELS else {})}
                for name, row in stages.items() if name in _STAGES and isinstance(row, dict)
                and row.get("status") in ("running", "completed", "failed", "partial", "skipped")
            }
        if type(data.get("item_count")) is int:
            cleaned["item_count"] = data["item_count"]
        sources = data.get("sources")
        if isinstance(sources, dict):
            cleaned["sources"] = {
                name: {"status": row["status"], **{key: row[key] for key in ("count", "fetched", "ms")
                                                    if type(row.get(key)) is int}}
                for name, row in sources.items()
                if len(name) <= 128 and isinstance(row, dict) and isinstance(row.get("status"), str)
                and row["status"] in _SOURCE_STATES
            }
        return cleaned
    except (OSError, ValueError):
        return {}


class RunProgress:
    def __init__(self, report: str | None):
        self.path = progress_path(Path(report)) if report else None
        self.data = {"phase": "search", "sources": {}, "stages": {}}

    def update(self, **values):
        if self.path is None:
            return
        self.data.update(values)
        try:
            _write_document(self.path, self.data)
        except OSError:
            pass  # Progress is optional. The report can still be generated.

    def sources(self, rows):
        self.data["sources"].update(rows)
        self.update()

    def stage(self, name, status, seconds=None, *, reason=None):
        row = self.data["stages"][name] = {"status": status, "seconds": seconds}
        if reason:
            row["reason"] = reason
        self.update()
