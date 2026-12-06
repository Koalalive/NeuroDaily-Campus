"""Small, per-report progress documents shared with the campus UI."""

import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile


PROGRESS_LIMIT = 64 * 1024
EVIDENCE_LIMIT = 24 * 1024 * 1024
_SOURCE_STATES = {"pending", "running", "ok", "empty", "partial", "failed", "timeout", "limited"}
_REPORT_STATE = re.compile(rb'(<html\b[^>]*\bdata-campus-state=")(base|final|partial|ended)(")', re.I)
_STAGES = {"search", "first_report", "ai", "geolocation", "topics", "report", "index"}


def report_state(report: Path) -> str | None:
    if report.is_symlink():
        return None
    try:
        with report.open("rb") as stream:
            match = _REPORT_STATE.search(stream.read(2048))
        return match[2].decode() if match else "legacy"
    except OSError:
        return None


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


def ingest_evidence(report: Path, profile: str, mode: str) -> None:
    from . import history

    path = evidence_path(report)
    try:
        with path.open("rb") as stream:
            raw = stream.read(EVIDENCE_LIMIT + 1)
        if len(raw) > EVIDENCE_LIMIT:
            return
        row = json.loads(raw)
        if row.get("profile") != profile or row["snapshot"].get("mode") != mode:
            return
        history.import_campus_report(report.name, row)
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return
    finally:
        path.unlink(missing_ok=True)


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
                       **({"seconds": row["seconds"]} if type(row.get("seconds")) in (float, int) else {})}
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

    def stage(self, name, status, seconds=None):
        self.data["stages"][name] = {"status": status, "seconds": seconds}
        self.update()
