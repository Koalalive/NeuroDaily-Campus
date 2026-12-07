"""jAccount sign-in and personal search workspaces for a campus deployment."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import re
import secrets
import sqlite3
import sys
import tempfile
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from threading import Event
from time import monotonic
from typing import Literal
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from jinja2 import Environment, PackageLoader, select_autoescape
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.concurrency import run_in_threadpool

from . import api_billing, app_settings, campus_sandbox, campus_schedule, config_revisions, sjtu_model
from .campus_accounts import Accounts, AuthenticationBusy, AuthGate, PASSWORD_MAX, PASSWORD_MIN, USERNAME
from .campus_config import clean_configuration, require_discovery_source, workspace_config
from .campus_optimization import CampusOptimizer
from .campus_queue import SearchQueue
from .campus_run_view import (EVIDENCE_LIMIT, PROGRESS_LIMIT, close_base_report, evidence_path, ingest_evidence,
                              progress_path, read_progress, recover_archive_evidence, report_profile, report_state)
from .campus_schedule import DailyRun, DailySettings
from .campus_sharing import ReportInvites, invite_digest
from .config import Config, ConfigurationChanged, revision_for, windows_with_hours
from .config_ops import _diff
from .desktop_page import render_empty_dashboard, render_workspace
from .history import render_workspace_history, report_evidence_id
from .optimization_api import router as optimization_router
from .optimization_ui import render_agent
from .presets import research_presets
from .profile_exchange import export_profile, import_profile, restore_research_config
from .report_feedback import attach_controls, router as feedback_router
from .report_security import protect_report
from .run_page import render_run_page
from .search import compile_search
from .search_lint import lint_config
from .settings_page import render_settings
from .ui_theme import inject_ui_theme
from .ui_translations import UI_LANGUAGES, localize_document
from .web_security import RequestPolicy
from .workspace_state import account_output

AUTHORITY = "https://jaccount.sjtu.edu.cn/oauth2/"
PROFILE_URL = "https://api.sjtu.edu.cn/v1/me/profile"
SESSION_COOKIE = "__Host-neurodaily-campus"
TUNNEL_SESSION_COOKIE = "neurodaily-campus-tunnel-session"
SHARE_COOKIE = "__Host-neurodaily-campus-share"
TUNNEL_SHARE_COOKIE = "neurodaily-campus-tunnel-share"
PROJECT_REPOSITORY = "https://github.com/Koalalive/NeuroDaily-Campus"
PROJECT_HOME = "https://koalalive.github.io/neurodaily/"
STATE_COOKIE = "__Host-neurodaily-login"
REPORT_NAME = re.compile(r"neurodaily_campus_\d{8}T\d{6}Z-[0-9a-f]{16}(?:-demo)?\.html")
WORKSPACE_NAME = re.compile(r"(?:local-[0-9a-f]{32}|[0-9a-f]{64})")
ACCOUNT_NAME = re.compile(r"[A-Za-z0-9_.@-]{1,128}")
TEMPLATES = Environment(loader=PackageLoader("neurodaily", "templates"),
                        autoescape=select_autoescape(default=True))
CAMPUS_ASSETS = Path(__file__).parent / "static" / "campus"
LOG = logging.getLogger(__name__)
AUTH_LOG = logging.getLogger("uvicorn.error")
SEARCH_WORKERS = 2
SEARCH_PENDING = 100


class CampusSettingsInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    preset: Literal["neuroscience", "oncology", "critical-care"] = "neuroscience"
    keywords: list[str] = Field(default_factory=list, max_length=30)
    query: str = Field(default="", max_length=2400)
    language: Literal["zh", "en", "ru"] = "zh"
    scheduled: DailySettings = Field(default_factory=DailySettings)

    @field_validator("keywords")
    @classmethod
    def normalize_keywords(cls, value):
        if any(len(term) > 100 for term in value):
            raise ValueError("每个关键词最多 100 个字符")
        return list(dict.fromkeys(term.strip() for term in value if term.strip()))

    @field_validator("query")
    @classmethod
    def validate_query(cls, value):
        compile_search({"query": value})
        return value.strip()


class CampusSettings(CampusSettingsInput):
    configuration: dict | None = None
    paused: bool = False


class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    demo: bool = False


class Preferences(BaseModel):
    language: Literal["zh", "en", "ru"]


class SearchJob(BaseModel):
    settings: CampusSettings
    filename: str
    demo: bool = False
    daily: DailyRun | None = None
    hours: int | None = None


def _save_json(path: Path, value: dict) -> None:
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _settings(workspace: Path) -> CampusSettings:
    path = workspace / "settings.json"
    if path.is_file():
        return CampusSettings.model_validate_json(path.read_bytes())
    return CampusSettings()


def _language(workspace: Path) -> str:
    try:
        config = json.loads((workspace / "ui.json").read_bytes())
        if config.get("language") in UI_LANGUAGES:
            return config["language"]
    except (OSError, ValueError, AttributeError):
        pass
    return "zh"


def _report_names(workspace: Path) -> list[str]:
    return sorted((p.name for p in (workspace / "output").glob("*.html")
                   if REPORT_NAME.fullmatch(p.name)), reverse=True)[:50]


def _config_tag(config: dict) -> str:
    payload = json.dumps(config, sort_keys=True, ensure_ascii=False).encode()
    return f'"{hashlib.sha256(payload).hexdigest()}"'


def _workspace_page(html: str, language: str, *, framed: bool = False, themed: bool = True) -> HTMLResponse:
    html = localize_document(inject_ui_theme(html) if themed else html, language)
    nonce = secrets.token_urlsafe(24)
    html = re.sub(r"<script(?=[\s>])", f'<script nonce="{nonce}"', html)
    ancestors = "'self'" if framed else "'none'"
    return HTMLResponse(html, headers={
        "Content-Security-Policy": f"default-src 'self'; script-src 'self' 'nonce-{nonce}'; "
                                   "script-src-attr 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
                                   f"object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors {ancestors}",
        "X-Frame-Options": "SAMEORIGIN" if framed else "DENY",
    })


def _read_daily_run(workspace: Path) -> DailyRun | None:
    try:
        attempt = DailyRun.model_validate_json((workspace / "scheduled-run.json").read_bytes())
        if REPORT_NAME.fullmatch(attempt.filename) and not attempt.filename.endswith("-demo.html"):
            return attempt
    except FileNotFoundError:
        pass
    except (OSError, ValueError):
        LOG.warning("Could not read a campus scheduled run")
    return None


def _saved_schedules(data_dir: Path) -> dict[Path, CampusSettings]:
    schedules = {}
    for workspace in data_dir.iterdir():
        if not WORKSPACE_NAME.fullmatch(workspace.name) or workspace.is_symlink() or not workspace.is_dir():
            continue
        if not (workspace / "settings.json").is_file():
            continue
        try:
            settings = _settings(workspace)
        except (OSError, ValueError):
            LOG.warning("Could not read a campus search configuration")
            continue
        schedules[workspace] = settings
    return schedules


def _report_filename(current: datetime, *, demo: bool = False) -> str:
    stamp = current.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    suffix = "-demo" if demo else ""
    return f"neurodaily_campus_{stamp}-{secrets.token_hex(8)}{suffix}.html"


def _report_time(filename: str) -> datetime:
    stamp = filename[len("neurodaily_campus_"):][:16]
    value = datetime.strptime(stamp, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
    return value.astimezone(campus_schedule.CAMPUS_TZ)


async def _exchange_code(code: str, callback: str, client_id: str, client_secret: str) -> dict:
    async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
        response = await client.post(AUTHORITY + "token", data={
            "grant_type": "authorization_code", "code": code, "redirect_uri": callback,
            "client_id": client_id, "client_secret": client_secret,
        })
        response.raise_for_status()
        token = response.json()["access_token"]
        response = await client.get(PROFILE_URL, headers={"Authorization": f"Bearer {token}"})
        response.raise_for_status()
        data = response.json()
        if data["errno"] != 0 or len(data["entities"]) != 1:
            raise ValueError("invalid jAccount profile response")
        return data["entities"][0]


class _ExpiringTokens:
    def __init__(self, ttl: int, capacity: int):
        self.ttl = ttl
        self.capacity = capacity
        self.items: dict[str, tuple[float, str]] = {}

    def issue(self, value: str) -> str:
        now = monotonic()
        self.items = {token: entry for token, entry in self.items.items() if entry[0] > now}
        if len(self.items) >= self.capacity:
            raise HTTPException(429, "请稍后再试")
        token = secrets.token_urlsafe(32)
        self.items[token] = (now + self.ttl, value)
        return token

    def read(self, token: str, *, consume: bool = False) -> str | None:
        deadline, value = (self.items.pop if consume else self.items.get)(token, (0, ""))
        return value if monotonic() < deadline else None


async def _generate_report(workspace: Path, settings: CampusSettings, preset: dict,
                           filename: str, *, demo: bool, sandbox_target: Path | None = None,
                           broker: str | None = None, mode: str = "manual", hours: int | None = None) -> None:
    config = workspace_config(settings, preset)
    if hours is not None:
        config["windows"] = windows_with_hours(config["windows"], hours)
    outputs = workspace / "output"
    outputs.mkdir(exist_ok=True, mode=0o700)
    config["output"].update(dir=str(outputs), campus_report="demo" if demo else "live")
    config["scheduled"].update(enabled=False, paused=True)
    config_dir = workspace / "config"
    config_dir.mkdir(exist_ok=True, mode=0o700)
    config_path = config_dir / "config.json"
    _save_json(config_path, config)
    _save_json(config_dir / "email.json", {"enabled": False})
    _save_json(config_dir / "webhooks.json", {"enabled": False})
    env = {key: os.environ[key] for key in ("PATH", "SYSTEMROOT", "LANG", "LC_ALL") if key in os.environ}
    env.update(HOME=str(workspace), USERPROFILE=str(workspace), NEURODAILY_HOME=str(workspace),
               NEURODAILY_NO_OPEN="1", NEURODAILY_NO_METRICS="1", NEURODAILY_CAMPUS_SOURCE_SECONDS="150",
               PYTHONUTF8="1", TZ="Asia/Shanghai", OMP_NUM_THREADS="1",
               OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1")
    if sandbox_target and broker:
        env[sjtu_model.BROKER_ENV] = campus_sandbox.SANDBOX_SOCKET
    elif not sandbox_target and (path := sjtu_model.key_path()):
        env[sjtu_model.KEY_FILE_ENV] = str(path)
    report_path = outputs / filename
    args = [sys.executable, "-m", "neurodaily", "--config", str(config_path), "run", "--no-open",
            "--mode", mode, "--output", str(report_path), "--lang", settings.language]
    if demo:
        args.append("--demo")
    if sandbox_target:
        args = campus_sandbox.report_command(args, workspace, broker)
    process = await asyncio.create_subprocess_exec(*args, env=env, stdin=asyncio.subprocess.DEVNULL,
                                                   stdout=asyncio.subprocess.DEVNULL,
                                                   stderr=asyncio.subprocess.DEVNULL)
    async def wait_for_report():
        if sandbox_target is None:
            await process.wait()
            return report_path.is_file()
        revision = progress_revision = evidence_revision = None
        while process.returncode is None:
            await asyncio.sleep(0.5)
            if not demo:
                evidence_revision = await run_in_threadpool(
                    campus_sandbox.publish_report, evidence_path(report_path), evidence_path(sandbox_target),
                    evidence_revision, limit=EVIDENCE_LIMIT,
                )
            revision = await run_in_threadpool(campus_sandbox.publish_report, report_path, sandbox_target, revision,
                                               interim_only=True)
            progress_revision = await run_in_threadpool(
                campus_sandbox.publish_report, progress_path(report_path), progress_path(sandbox_target),
                progress_revision, limit=PROGRESS_LIMIT,
            )
        await run_in_threadpool(campus_sandbox.publish_report, progress_path(report_path),
                                progress_path(sandbox_target), progress_revision, limit=PROGRESS_LIMIT)
        if not demo:
            await run_in_threadpool(campus_sandbox.publish_report, evidence_path(report_path),
                                    evidence_path(sandbox_target), evidence_revision, limit=EVIDENCE_LIMIT)
        return await run_in_threadpool(campus_sandbox.publish_report, report_path, sandbox_target, revision) is not None

    try:
        published = await asyncio.wait_for(wait_for_report(), timeout=600)
        if process.returncode != 0 or not published:
            raise RuntimeError("report process failed")
    finally:
        if process.returncode is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            await process.wait()


def create_campus_app(data_dir: Path, origin: str, client_id: str = "", client_secret: str = "",
                      *, allowed_accounts: frozenset[str] | None = None,
                      local_auth: bool = False, sandbox: bool = False) -> FastAPI:
    parsed = urlsplit(origin)
    port = parsed.port
    https = parsed.scheme == "https"
    tunnel = local_auth and parsed.scheme == "http" and parsed.hostname == "127.0.0.1" and port is not None
    if (not (https or tunnel) or not parsed.hostname or parsed.username is not None
            or parsed.path or parsed.query or parsed.fragment or port == (443 if https else 80)
            or origin != f"{parsed.scheme}://{parsed.netloc.lower()}"):
        raise ValueError("请设置 HTTPS 站点地址，或通过 SSH 隧道使用 http://127.0.0.1:<本机端口>")
    if not local_auth and not (client_id and client_secret):
        raise ValueError("请配置 jAccount 客户端标识和密钥")
    data_dir = data_dir.expanduser().resolve()
    data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    if data_dir.stat().st_mode & 0o077:
        raise ValueError("校园数据目录只应对服务账号开放（chmod 700）")
    model_key = sjtu_model.key_path()
    model_queue = sjtu_model.RequestQueue.for_key(model_key) if model_key else None
    accounts = Accounts(data_dir) if local_auth else None
    invites = ReportInvites(data_dir)
    login_gate = AuthGate(3, 128)
    registration_gate = AuthGate(1, 64)
    audit_key = secrets.token_bytes(32)
    last_throttled = {}
    session_cookie = SESSION_COOKIE if https else TUNNEL_SESSION_COOKIE
    share_cookie = SHARE_COOKIE if https else TUNNEL_SHARE_COOKIE
    callback = origin + "/auth/callback"
    sessions = _ExpiringTokens(8 * 3600, 4096)
    share_sessions = _ExpiringTokens(8 * 3600, 4096)
    states = _ExpiringTokens(300, 256)
    jobs: dict[Path, tuple[SearchJob, asyncio.Task]] = {}
    pending: dict[Path, SearchJob] = {}
    queue_store = SearchQueue(data_dir)
    schedules: dict[Path, CampusSettings] = {}
    last_runs: dict[Path, DailyRun | None] = {}
    schedule_updated = asyncio.Event()
    optimization_updated = asyncio.Event()
    optimization_pending: dict[Path, None] = {}
    optimization_stop = Event()
    optimization_loop = None
    preview_slot = asyncio.Semaphore(1)
    stopping = False
    broker_socket = None
    presets = dict(zip(("neuroscience", "oncology", "critical-care"), research_presets()))

    def read_status(workspace: Path) -> dict:
        try:
            value = json.loads((workspace / "run-status.json").read_bytes())
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}

    def persist_status(workspace: Path, state: str, *, job: SearchJob | None = None, **values) -> None:
        try:
            path = workspace / "run-status.json"
            previous = read_status(workspace)
            payload = previous if job is None or previous.get("filename") == job.filename else {}
            if job is not None:
                payload.update(filename=job.filename, automatic=bool(job.daily))
            _save_json(path, {**payload, **values, "status": state})
        except (OSError, ValueError):
            LOG.warning("Could not persist campus run status")

    def last_daily_run(workspace: Path) -> DailyRun | None:
        if workspace in last_runs:
            return last_runs[workspace]
        attempt = queue_store.daily(workspace.name) or _read_daily_run(workspace)
        last_runs[workspace] = attempt
        return attempt

    def schedule_status(workspace: Path) -> dict:
        saved = (workspace / "settings.json").is_file()
        settings = schedules.get(workspace) or (_settings(workspace) if saved else CampusSettings())
        timing = settings.scheduled
        configured = saved and timing.enabled
        enabled = configured and not settings.paused
        last = last_daily_run(workspace) if saved else None
        current = campus_schedule.campus_now()
        due = campus_schedule.next_run(timing, last, current) if enabled else None
        active = jobs.get(workspace)
        queued = pending.get(workspace)
        if not configured:
            state = "disabled" if saved else "unsaved"
        elif settings.paused:
            state = "paused"
        elif active and active[0].daily:
            state = "running"
        elif (queued and queued.daily) or (due and due <= current):
            state = "waiting"
        elif last and last.state == "failed" and due and due.date() == current.date():
            state = "retrying"
        else:
            state = "scheduled"
        return {"backend": "campus", "loaded": configured, "enabled": enabled, "paused": settings.paused,
                "state": state, "schedule": f"{timing.hour:02d}:{timing.minute:02d}",
                "next_run": due.isoformat() if due else None, "due_now": bool(due and due <= current),
                "last_run": ({**last.model_dump(mode="json"), "status": last.state} if last else None)}

    def complete_job(workspace: Path, job: SearchJob, state: str, reason: str | None = None,
                     *, evidence_ready: bool | None = None):
        now = campus_schedule.campus_now()
        attempt = None
        if job.daily:
            daily_state = "failed" if reason else state
            attempt = job.daily.model_copy(update={"state": daily_state, "attempts": job.daily.attempts + 1,
                                                  "finished_at": now, "reason": reason})
        report = workspace / "output" / job.filename
        progress = read_progress(report)
        previous = read_status(workspace)
        started_at = previous.get("started_at") if previous.get("filename") == job.filename else None
        duration = None
        if isinstance(started_at, str) and reason not in {"expired", "schedule_disabled"}:
            try:
                duration = max(0, round((now - datetime.fromisoformat(started_at)).total_seconds(), 1))
            except (TypeError, ValueError):
                pass
        outcome = {"filename": job.filename, "status": state, "reason": reason,
                   "finished_at": now.isoformat(), "automatic": bool(job.daily), "evidence_ready": evidence_ready,
                   "attempt": attempt.attempts if attempt else 1, "duration_seconds": duration,
                   "report_ready": report_state(report) is not None, "item_count": progress.get("item_count", "—"),
                   "source_counts": {source: row["count"] for source, row in progress.get("sources", {}).items()
                                     if "count" in row}}
        queue_store.finish(workspace.name, job.filename, attempt, outcome)
        persist_status(workspace, state, job=job, reason=reason, finished_at=outcome["finished_at"],
                       evidence_ready=evidence_ready)
        if attempt:
            last_runs[workspace] = attempt

    def ensure_report_evidence(report: Path, job: SearchJob) -> bool:
        profile = workspace_config(job.settings, presets[job.settings.preset]["config"])["profile"]
        mode = "daily" if job.daily else "manual"
        with account_output(report.parent):
            return (ingest_evidence(report, profile, mode) or bool(report_evidence_id(report.name))
                    or recover_archive_evidence(report, _report_time(job.filename), profile, mode))

    async def generate(workspace: Path, job: SearchJob):
        state = "failed"
        reason = None
        evidence_ready = None
        report = workspace / "output" / job.filename
        try:
            if job.daily and not campus_schedule.can_catch_up(job.daily.day, campus_schedule.campus_now()):
                reason = "expired"
                if report_state(report):
                    state = "partial"
                    await run_in_threadpool(close_base_report, report)
                return
            config = presets[job.settings.preset]["config"]
            mode = "daily" if job.daily else "manual"
            overrides = {"hours": job.hours} if job.hours is not None else {}
            if not job.demo:
                try:
                    require_discovery_source(Config.from_dict(workspace_config(job.settings, config)))
                except ValueError:
                    reason = "no_discovery_source"
                    return
            if sandbox:
                output = workspace / "output"
                output.mkdir(exist_ok=True, mode=0o700)
                with tempfile.TemporaryDirectory(prefix="worker-", dir=workspace) as work:
                    await _generate_report(Path(work), job.settings, config, job.filename, demo=job.demo,
                                           sandbox_target=output / job.filename, mode=mode,
                                           broker=None if job.demo else broker_socket, **overrides)
            else:
                await _generate_report(workspace, job.settings, config, job.filename, demo=job.demo, mode=mode, **overrides)
            saved = report_state(report)
            state = "partial" if saved == "partial" else "completed"
            if not job.demo and (sandbox or saved in {"final", "partial"}):
                evidence_ready = await run_in_threadpool(ensure_report_evidence, report, job)
                if not evidence_ready:
                    state, reason = "partial", "evidence_missing"
        except Exception as exc:
            reason = "timeout" if isinstance(exc, TimeoutError) else "worker_error"
            LOG.warning("Campus report failed (%s)", type(exc).__name__)
            saved = report_state(report)
            if saved == "final":
                evidence_ready = await run_in_threadpool(ensure_report_evidence, report, job)
                state, reason = ("completed", None) if evidence_ready else ("partial", "evidence_missing")
            elif saved in {"base", "partial", "ended"}:
                state = "partial"
                try:
                    await run_in_threadpool(close_base_report, report)
                except OSError:
                    LOG.warning("Could not finalize the partial campus report")
        finally:
            if not stopping:
                try:
                    complete_job(workspace, job, state, reason, evidence_ready=evidence_ready)
                except sqlite3.Error:
                    LOG.exception("Could not record campus job completion")
            jobs.pop(workspace, None)
            start_jobs()
            schedule_updated.set()

    def start_jobs():
        while not stopping and pending and len(jobs) < SEARCH_WORKERS:
            workspace = next(iter(pending))
            job = pending.pop(workspace)
            try:
                progress_path(workspace / "output" / job.filename).unlink(missing_ok=True)
            except OSError:
                LOG.warning("Could not reset campus job progress")
            persist_status(workspace, "running", job=job, started_at=campus_schedule.campus_now().isoformat(),
                           finished_at=None, reason=None)
            jobs[workspace] = job, asyncio.create_task(generate(workspace, job))

    def enqueue(workspace: Path, job: SearchJob) -> str:
        queue_store.enqueue(workspace.name, job.filename, job.model_dump_json(), job.daily)
        if job.daily:
            last_runs[workspace] = job.daily
        persist_status(workspace, "queued", job=job, started_at=None, finished_at=None, reason=None)
        pending[workspace] = job
        start_jobs()
        return "running" if workspace in jobs else "queued"

    async def run_schedules():
        while True:
            current = campus_schedule.campus_now()
            for workspace, settings in schedules.items():
                if len(pending) >= SEARCH_PENDING:
                    break
                if settings.paused or not settings.scheduled.enabled or workspace in jobs or workspace in pending:
                    continue
                last = last_daily_run(workspace)
                slot = campus_schedule.next_slot(settings.scheduled, last, current)
                if slot is None or slot[0] > current:
                    continue
                _, day = slot
                attempt = (last.model_copy(update={"state": "pending"})
                           if last and last.day == day
                           else DailyRun(day=day, filename=_report_filename(current)))
                try:
                    enqueue(workspace, SearchJob(settings=settings, filename=attempt.filename, daily=attempt))
                except sqlite3.Error:
                    LOG.warning("Could not persist campus scheduled submission")
            try:
                await asyncio.wait_for(schedule_updated.wait(), timeout=campus_schedule.POLL_SECONDS)
            except asyncio.TimeoutError:
                pass
            schedule_updated.clear()

    def recover_jobs():
        current = campus_schedule.campus_now()
        for owner, filename, payload in queue_store.jobs():
            workspace = data_dir / owner
            if (not WORKSPACE_NAME.fullmatch(owner) or workspace.is_symlink() or not workspace.is_dir()
                    or not REPORT_NAME.fullmatch(filename)):
                queue_store.finish(owner, filename)
                continue
            try:
                job = SearchJob.model_validate_json(payload)
            except ValueError:
                LOG.warning("Invalid campus job snapshot")
                queue_store.finish(owner, filename)
                continue
            if job.filename != filename or (job.daily and job.daily.filename != filename):
                queue_store.finish(owner, filename)
                continue
            report = workspace / "output" / filename
            saved = report_state(report)
            if saved in {"final", "partial"}:
                indexed = job.demo or ensure_report_evidence(report, job)
                state = "completed" if saved == "final" and indexed else "partial"
                complete_job(workspace, job, state, None if indexed else "evidence_missing",
                             evidence_ready=None if job.demo else indexed)
            elif job.daily and (
                not schedule_status(workspace)["enabled"] or not campus_schedule.can_catch_up(job.daily.day, current)
            ):
                close_base_report(report)
                complete_job(workspace, job, "partial" if saved else "failed",
                             "schedule_disabled" if not schedule_status(workspace)["enabled"] else "expired")
            else:
                pending[workspace] = job
                persist_status(workspace, "queued", job=job, started_at=None, finished_at=None, reason=None)

    @asynccontextmanager
    async def lifespan(_app):
        nonlocal stopping, broker_socket, optimization_loop
        async with AsyncExitStack() as stack:
            stopping = False
            optimization_loop = asyncio.get_running_loop()
            optimization_stop.clear()
            last_runs.clear()
            schedules.clear()
            if sandbox and model_key:
                broker_socket = await stack.enter_async_context(campus_sandbox.model_gateway(model_key))
            schedules.update(await run_in_threadpool(_saved_schedules, data_dir))
            await run_in_threadpool(recover_jobs)
            start_jobs()
            scheduler = asyncio.create_task(run_schedules())
            optimization_pending.update(dict.fromkeys(
                path for path in data_dir.iterdir() if WORKSPACE_NAME.fullmatch(path.name)
                and not path.is_symlink() and (path / "output" / "search_optimization.db").is_file()
            ))
            optimization = asyncio.create_task(run_optimization())
            try:
                yield
            finally:
                stopping = True
                optimization_stop.set()
                optimization.cancel()
                scheduler.cancel()
                await asyncio.gather(scheduler, optimization, return_exceptions=True)
                pending.clear()
                tasks = [task for _, task in jobs.values()]
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)
    app.mount("/campus-assets", StaticFiles(directory=CAMPUS_ASSETS), name="campus-assets")
    app.mount("/static/optimization", StaticFiles(directory=CAMPUS_ASSETS.parent / "optimization"),
              name="optimization_assets")
    app.mount("/static/report", StaticFiles(directory=CAMPUS_ASSETS.parent / "report"), name="report_assets")
    app.add_middleware(RequestPolicy, allowed_hosts={parsed.hostname}, public_origin=origin, rate_limits={})

    @app.middleware("http")
    async def secure_responses(request: Request, call_next):
        if tunnel and request.headers.get("host") != parsed.netloc:
            return HTMLResponse("请使用 SSH 隧道的本机地址访问", status_code=400)
        if request.method not in {"GET", "HEAD", "OPTIONS"} and request.headers.get("origin") != origin:
            return HTMLResponse("请求来源无效", status_code=403)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "same-origin" if local_auth else "no-referrer"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers.setdefault("X-Frame-Options", "DENY")
        if "Content-Security-Policy" not in response.headers:
            response.headers["Content-Security-Policy"] = (
                "default-src 'self'; style-src 'self' 'unsafe-inline'; object-src 'none'; "
                "base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
            )
        return response

    def workspace_for(request: Request) -> Path | None:
        key = sessions.read(request.cookies.get(session_cookie, ""))
        return data_dir / key if key else None

    def auth_page(error: str = "", status_code: int = 200, *, register: bool = False,
                  username: str = ""):
        return HTMLResponse(TEMPLATES.get_template("campus.html.j2").render(
            local_auth=local_auth,
            password_min=PASSWORD_MIN, password_max=PASSWORD_MAX, auth_error=error,
            register=register, username=username[:32]),
            status_code=status_code)

    def open_session(request: Request, key: str):
        (data_dir / key).mkdir(exist_ok=True, mode=0o700)
        sessions.read(request.cookies.get(session_cookie, ""), consume=True)
        response = RedirectResponse("/", status_code=303)
        response.set_cookie(session_cookie, sessions.issue(key), max_age=sessions.ttl,
                            secure=https, httponly=True, samesite="lax")
        return response

    async def require_workspace(request: Request) -> Path:
        workspace = workspace_for(request)
        if workspace is None:
            raise HTTPException(401, "请先登录")
        return workspace

    async def workspace_optimizer(request: Request, workspace: Path = Depends(require_workspace)):
        with account_output(workspace / "output"):
            yield optimizer_for(workspace)
        if request.method == "POST" and (request.url.path.endswith("/messages") or "/runs/" in request.url.path):
            optimization_pending[workspace] = None
            optimization_updated.set()

    app.include_router(optimization_router(dependency=workspace_optimizer))
    app.include_router(feedback_router(dependency=workspace_optimizer, match_embedded_id=False, expected_origin=origin))

    @app.get("/", response_class=HTMLResponse)
    @app.get("/desktop", response_class=HTMLResponse)
    async def dashboard(request: Request):
        workspace = workspace_for(request)
        if workspace is None:
            return auth_page()
        names = _report_names(workspace)
        date = _report_time(names[0]).date().isoformat() if names else ""
        language = _language(workspace)
        return _workspace_page(render_workspace(language, 0, date, campus=True), language, themed=False)

    @app.get("/settings", response_class=HTMLResponse)
    async def settings_page(request: Request):
        workspace = workspace_for(request)
        if workspace is None:
            return RedirectResponse("/", status_code=303)
        return _workspace_page(render_settings(campus=True), _language(workspace), framed=True)

    @app.get("/run", response_class=HTMLResponse)
    async def run_page(request: Request):
        workspace = workspace_for(request)
        if workspace is None:
            return RedirectResponse("/", status_code=303)
        return _workspace_page(render_run_page(campus=True), _language(workspace), framed=True)

    @app.get("/agent", response_class=HTMLResponse)
    async def agent_page(request: Request):
        workspace = workspace_for(request)
        if workspace is None:
            return RedirectResponse("/", status_code=303)
        return _workspace_page(render_agent(campus=True), _language(workspace), framed=True)

    @app.get("/api/billing")
    def billing(days: int = Query(30, ge=1, le=3650), limit: int = Query(50, ge=1, le=250),
                offset: int = Query(0, ge=0), purpose: str | None = None, optimization_run_id: str | None = None,
                workspace: Path = Depends(require_workspace)):
        with account_output(workspace / "output"):
            try:
                return api_billing.billing_report(days, limit, offset, purpose,
                                                  optimization_run_id=optimization_run_id)
            except ValueError as exc:
                raise HTTPException(400, str(exc)) from None

    @app.get("/history", response_class=HTMLResponse)
    async def history_page(request: Request):
        workspace = workspace_for(request)
        if workspace is None:
            return RedirectResponse("/", status_code=303)
        names = set(_report_names(workspace))
        rows = []
        results = await run_in_threadpool(queue_store.history, workspace.name)
        known = {value["filename"] for value in results}
        results.extend({"filename": name} for name in names - known)
        for saved in results:
            name = saved["filename"]
            if not REPORT_NAME.fullmatch(name):
                continue
            progress = read_progress(workspace / "output" / name)
            available = name in names and saved.get("report_ready", True)
            rows.append({**saved, "report_path": name if available else "",
                         "status": saved.get("status", "report_ready"),
                         "item_count": saved.get("item_count", progress.get("item_count", "—")),
                         "finished_at": saved.get("finished_at") or _report_time(name).isoformat(),
                         "source_counts": saved.get("source_counts", {
                             source: row["count"] for source, row in progress.get("sources", {}).items() if "count" in row
                         })})
        rows.sort(key=lambda row: row["finished_at"], reverse=True)
        for index, row in enumerate(rows, 1):
            row["id"] = index
        return _workspace_page(render_workspace_history(rows, campus=True),
                               _language(workspace), framed=True)

    @app.get("/runs", response_class=HTMLResponse)
    async def runs_page(request: Request):
        return RedirectResponse("/history" if workspace_for(request) else "/", status_code=303)

    @app.get("/auth/register", response_class=HTMLResponse)
    async def registration_page(request: Request):
        if not local_auth or workspace_for(request) is not None:
            return RedirectResponse("/", status_code=303)
        return auth_page(register=True)

    @app.get("/auth/login")
    async def login():
        if local_auth:
            return RedirectResponse("/", status_code=303)
        state = states.issue("login")
        response = RedirectResponse(AUTHORITY + "authorize?" + urlencode({
            "response_type": "code", "scope": "basic", "client_id": client_id,
            "redirect_uri": callback, "state": state,
        }), status_code=303)
        response.set_cookie(STATE_COOKIE, state, max_age=states.ttl, secure=True, httponly=True, samesite="lax")
        return response

    @app.get("/auth/callback")
    async def finish_login(request: Request, code: str = "", state: str = ""):
        if local_auth:
            raise HTTPException(404, "当前使用本地账号登录")
        browser_state = request.cookies.get(STATE_COOKIE, "")
        if (not re.fullmatch(r"[A-Za-z0-9_-]{43}", state) or not state == browser_state
                or not states.read(state, consume=True) or not 0 < len(code) <= 2048):
            raise HTTPException(400, "登录请求已失效，请返回首页重试")
        try:
            profile = await _exchange_code(code, callback, client_id, client_secret)
            account = profile["account"]
            identifier = profile["id"]
            if (not isinstance(account, str) or not ACCOUNT_NAME.fullmatch(account)
                    or not isinstance(identifier, str) or not 0 < len(identifier) <= 128
                    or profile["kind"] != "canvas.profile"):
                raise ValueError("invalid profile")
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as exc:
            raise HTTPException(502, "jAccount 验证失败，请重新登录") from exc
        account = account.casefold()
        if allowed_accounts is not None and account not in allowed_accounts:
            raise HTTPException(403, "此账号尚未加入试点")
        key = hashlib.sha256(json.dumps([AUTHORITY, identifier.casefold(), account]).encode()).hexdigest()
        response = open_session(request, key)
        response.delete_cookie(STATE_COOKIE, secure=True, httponly=True, samesite="lax")
        return response

    @app.post("/auth/login")
    @app.post("/auth/register")
    async def local_login(request: Request):
        if accounts is None:
            raise HTTPException(404, "当前使用 jAccount 登录")
        register = request.url.path == "/auth/register"
        if request.headers.get("content-type", "").split(";", 1)[0].lower() != (
                "application/x-www-form-urlencoded"):
            raise HTTPException(415, "请通过登录页面提交")
        body = await request.body()
        try:
            if len(body) > 4096:
                raise ValueError
            form = parse_qs(body.decode("ascii"), keep_blank_values=True, max_num_fields=2, errors="strict")
            username, = form["username"]
            password, = form["password"]
            username = username.strip()
        except (KeyError, ValueError):
            return auth_page("请填写用户名和密码", 400, register=register)
        if (not username.isascii() or not USERNAME.fullmatch(username.lower())
                or not PASSWORD_MIN <= len(password) <= PASSWORD_MAX):
            error = "用户名或密码错误"
            if register:
                error = "用户名须为 3–32 位字母、数字或 . _ -，密码须为 12–128 个字符"
            return auth_page(error, 400 if register else 401, register=register, username=username)
        action = accounts.register if register else accounts.authenticate
        gate = registration_gate if register else login_gate
        event = "register" if register else "login"
        fingerprint = hmac.digest(audit_key, username.lower().encode(), "sha256").hex()[:16]
        try:
            key = await gate.check(action, username.lower(), password)
        except AuthenticationBusy:
            now = monotonic()
            if now - last_throttled.get(event, float("-inf")) >= 10:
                last_throttled[event] = now
                AUTH_LOG.warning("campus auth %s limited", event)
            response = auth_page("请求较多，请稍后重试", 429, register=register, username=username)
            response.headers["Retry-After"] = "30"
            return response
        AUTH_LOG.info("campus auth %s %s account=%s", event, "success" if key else "denied", fingerprint)
        if not key:
            return auth_page("用户名不可用" if register else "用户名或密码错误",
                                  409 if register else 401, register=register, username=username)
        return open_session(request, key)

    @app.post("/auth/logout")
    async def logout(request: Request):
        sessions.read(request.cookies.get(session_cookie, ""), consume=True)
        response = RedirectResponse("/", status_code=303)
        response.delete_cookie(session_cookie, secure=https, httponly=True, samesite="lax")
        return response

    def get_config(workspace: Path) -> dict:
        settings = _settings(workspace)
        return workspace_config(settings, presets[settings.preset]["config"])

    @lru_cache(maxsize=128)
    def optimizer_for(workspace: Path):
        return CampusOptimizer(workspace, get_config, commit_optimization)

    def commit_optimization(workspace, config, *, expected_version, origin, provenance):
        async def commit():
            if Config.from_dict(get_config(workspace)).version() != expected_version:
                raise ConfigurationChanged("当前检索配置已改变，请重新试跑。")
            put_config(workspace, config.to_dict(), origin=origin, provenance=provenance)

        if optimization_loop is None or optimization_stop.is_set():
            raise RuntimeError("校园优化服务正在停止")
        asyncio.run_coroutine_threadsafe(commit(), optimization_loop).result(timeout=15)

    def tick_optimization(workspace):
        with account_output(workspace / "output"):
            engine = optimizer_for(workspace)
            if engine.store.path.exists():
                engine.tick(optimization_stop)

    async def run_optimization():
        while True:
            if not optimization_pending:
                optimization_updated.clear()
                await optimization_updated.wait()
            workspace = next(iter(optimization_pending))
            optimization_pending.pop(workspace)
            try:
                await run_in_threadpool(tick_optimization, workspace)
            except Exception as exc:
                LOG.warning("Campus optimisation task failed (%s)", type(exc).__name__)

    def update_settings(workspace: Path, settings: CampusSettings, *, origin="settings", provenance=None) -> None:
        revision_dir = workspace / "output"
        previous = Config.from_dict(get_config(workspace))
        _save_json(workspace / "settings.json", settings.model_dump())
        try:
            config_revisions.record_account_revision(revision_dir, previous)
            config_revisions.record_account_revision(revision_dir, Config.from_dict(get_config(workspace)), origin, provenance)
        except (OSError, sqlite3.Error):
            LOG.warning("Campus configuration revision indexing deferred")
        schedules[workspace] = settings
        queued = pending.get(workspace)
        if queued and queued.daily and queued.settings != settings:
            queue_store.finish(workspace.name, queued.filename)
            pending.pop(workspace)
            persist_status(workspace, "interrupted", job=queued, reason="schedule_changed")
        schedule_updated.set()

    def put_config(workspace: Path, draft: dict, *, origin="settings", provenance=None) -> dict:
        clean = clean_configuration(draft)
        old = _settings(workspace)
        timing = DailySettings.model_validate({**old.scheduled.model_dump(), **{
            key: val for key, val in draft.get("scheduled", {}).items() if key in DailySettings.model_fields
        }})
        validated = CampusSettings.model_validate({**old.model_dump(), "configuration": clean,
                                                  "scheduled": timing.model_dump(),
                                                  "language": draft.get("output", {}).get("report_language", old.language)})
        update_settings(workspace, validated, origin=origin, provenance=provenance)
        return get_config(workspace)

    def configuration_conflict(request: Request, workspace: Path):
        version = request.headers.get("If-Match")
        if version and version != _config_tag(get_config(workspace)):
            return JSONResponse({"error": "设置已在其他页面修改，请重新加载。", "code": "configuration_changed"},
                                status_code=409)
        return None

    @app.get("/api/config")
    async def desktop_config(workspace: Path = Depends(require_workspace)):
        data = get_config(workspace)
        return JSONResponse(data, headers={"ETag": _config_tag(data)})

    @app.get("/api/config/presets")
    async def desktop_presets(_workspace: Path = Depends(require_workspace)):
        return list(presets.values())

    @app.get("/api/ai/settings")
    async def desktop_ai_settings(_workspace: Path = Depends(require_workspace)):
        return {"enabled": model_key is not None, "model": sjtu_model.MODEL if model_key else "",
                "display_name": "DeepSeek V4 Flash" if model_key else ""}

    @app.post("/api/config")
    async def desktop_config_save(draft: dict, request: Request, workspace: Path = Depends(require_workspace)):
        if conflict := configuration_conflict(request, workspace):
            return conflict
        try:
            data = put_config(workspace, draft)
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True}, headers={"ETag": _config_tag(data)})

    @app.get("/api/config/revisions")
    def desktop_revisions(before: int | None = Query(None, ge=1, le=2**63-1),
                          workspace: Path = Depends(require_workspace)):
        cfg = Config.from_dict(get_config(workspace))
        config_revisions.record_account_revision(workspace / "output", cfg)
        return {"revisions": config_revisions.account_revisions(workspace / "output", before=before),
                "current_revision": revision_for(cfg)}

    @app.get("/api/config/revisions/{revision_id}")
    def desktop_revision(revision_id: int, workspace: Path = Depends(require_workspace)):
        try:
            metadata, document = config_revisions.account_revision(workspace / "output", revision_id)
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from None
        data = get_config(workspace)
        cfg = Config.from_dict(data)
        diff = _diff(export_profile(cfg)["config"], export_profile(Config.from_dict(document))["config"])
        return JSONResponse({**metadata, "diff": diff, "current_revision": revision_for(cfg)},
                            headers={"ETag": _config_tag(data)})

    @app.post("/api/config/revisions/{revision_id}/restore")
    async def desktop_revision_restore(revision_id: int, request: Request, workspace: Path = Depends(require_workspace)):
        if not request.headers.get("If-Match"):
            return JSONResponse({"error": "请先查看这个版本。"}, status_code=428)
        if conflict := configuration_conflict(request, workspace):
            return conflict
        try:
            metadata, document = config_revisions.account_revision(workspace / "output", revision_id)
            draft = restore_research_config(Config.from_dict(get_config(workspace)), document)
            updated = put_config(workspace, draft, origin="restore", provenance={"restored_revision": metadata["id"]})
        except LookupError as exc:
            return JSONResponse({"error": str(exc)}, status_code=404)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True}, headers={"ETag": _config_tag(updated)})

    @app.post("/api/search/preview")
    async def desktop_preview(draft: dict, workspace: Path = Depends(require_workspace)):
        from .digest import preview_search

        if preview_slot.locked():
            return JSONResponse({"error": "校园搜索预览正忙，请稍后重试。"}, status_code=429)
        try:
            configuration = clean_configuration(draft)
            config = Config.from_dict({**draft, **configuration})
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        with account_output(workspace / "output"):
            async with preview_slot:
                return await run_in_threadpool(preview_search, config, source_seconds=25)

    @app.post("/api/config/reset")
    async def desktop_config_reset(request: Request, workspace: Path = Depends(require_workspace)):
        if conflict := configuration_conflict(request, workspace):
            return conflict
        update_settings(workspace, CampusSettings(), origin="reset")
        return JSONResponse({"ok": True}, headers={"ETag": _config_tag(get_config(workspace))})

    @app.post("/api/config/lint")
    async def desktop_lint(draft: dict, _workspace: Path = Depends(require_workspace)):
        try:
            config = Config.from_dict(clean_configuration(draft))
            return await run_in_threadpool(lint_config, config, records=())
        except ValueError as exc:
            return JSONResponse({"errors": [str(exc)]}, status_code=400)

    @app.get("/api/config/export")
    async def desktop_config_export(workspace: Path = Depends(require_workspace)):
        return JSONResponse(export_profile(Config.from_dict(get_config(workspace))), headers={
            "Content-Disposition": 'attachment; filename="neurodaily-profile.json"',
        })

    personal_sections = {"output": {"topic_map", "topic_ai_labels", "topic_concurrency",
                                    "report_language", "ai_summary", "geo_enabled"},
                         "scheduled": {"enabled", "hour", "minute", "on_this_day"}}

    @app.get("/api/app-settings/export")
    async def desktop_app_settings_export(workspace: Path = Depends(require_workspace)):
        config = get_config(workspace)
        sections = {name: {key: value for key, value in config[name].items() if key in allowed}
                    for name, allowed in personal_sections.items()}
        sections["ui"] = {"language": _language(workspace)}
        return JSONResponse({"format": app_settings.FORMAT, "version": app_settings.VERSION, "settings": sections},
                            headers={"Content-Disposition": 'attachment; filename="neurodaily-app-settings.json"'})

    @app.post("/api/app-settings/import")
    async def desktop_app_settings_import(document: dict, request: Request,
                                          workspace: Path = Depends(require_workspace)):
        if conflict := configuration_conflict(request, workspace):
            return conflict
        sections = document.get("settings")
        if (document.get("format") != app_settings.FORMAT or document.get("version") != app_settings.VERSION
                or not isinstance(sections, dict)):
            return JSONResponse({"error": "需要有效的 NeuroDaily 应用设置文件。"}, status_code=400)
        draft = get_config(workspace)
        try:
            for name, allowed in personal_sections.items():
                draft[name] = app_settings._merge(draft[name], sections.get(name, {}), allowed)
            ui = Preferences.model_validate(sections["ui"]) if "ui" in sections else None
            saved = put_config(workspace, draft, origin="import")
            if ui:
                _save_json(workspace / "ui.json", ui.model_dump())
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True}, headers={"ETag": _config_tag(saved)})

    @app.post("/api/config/import")
    async def desktop_config_import(draft: dict, request: Request, apply: bool = False,
                                    workspace: Path = Depends(require_workspace)):
        if conflict := configuration_conflict(request, workspace):
            return conflict
        current = get_config(workspace)
        try:
            imported, summary = import_profile(draft, Config.from_dict(current))
            data = imported.to_dict()
            if apply:
                current = put_config(workspace, data, origin="import")
            else:
                clean_configuration(data)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True, "applied": apply, "summary": summary},
                            headers={"ETag": _config_tag(current)})

    @app.get("/api/ui/preferences")
    async def desktop_preferences(workspace: Path = Depends(require_workspace)):
        return {"language": _language(workspace)}

    @app.post("/api/ui/preferences")
    async def desktop_preferences_save(preferences: Preferences, workspace: Path = Depends(require_workspace)):
        _save_json(workspace / "ui.json", preferences.model_dump())
        return preferences

    @app.get("/api/launchd/status")
    async def desktop_schedule(workspace: Path = Depends(require_workspace)):
        return schedule_status(workspace)

    @app.post("/api/service/{action}")
    async def desktop_pause(action: Literal["pause", "resume"], workspace: Path = Depends(require_workspace)):
        settings = _settings(workspace)
        if not (workspace / "settings.json").is_file() or not settings.scheduled.enabled:
            return JSONResponse({"error": "请先启用定时检索。"}, status_code=409)
        update_settings(workspace, settings.model_copy(update={"paused": action == "pause"}))
        return {"ok": True}

    @app.get("/api/service/diagnose")
    async def desktop_diagnostics(workspace: Path = Depends(require_workspace)):
        status = await reports(workspace)
        task = status.get("search")
        return {"checked_at": campus_schedule.campus_now().isoformat(), "scheduler": await desktop_schedule(workspace),
                "task": task, "sources": (task or {}).get("sources", {}), "email": {"enabled": False},
                "service": {"profile": get_config(workspace)["profile"]}}

    @app.get("/api/settings")
    async def get_settings(workspace: Path = Depends(require_workspace)):
        return _settings(workspace).model_dump(exclude={"configuration", "paused"})

    @app.put("/api/settings")
    async def save_settings(draft: CampusSettingsInput, workspace: Path = Depends(require_workspace)):
        existing = _settings(workspace)
        inputs = draft.model_dump(exclude_unset=True)
        if "scheduled" in inputs:
            inputs["scheduled"] = {**existing.scheduled.model_dump(), **inputs["scheduled"]}
        if "preset" in inputs and inputs["preset"] != existing.preset:
            inputs["configuration"] = None
        elif existing.configuration and ("keywords" in inputs or "query" in inputs):
            if "keywords" in inputs:
                existing.configuration["global_keywords"] = inputs["keywords"]
            if "query" in inputs:
                existing.configuration.setdefault("search", {})["query"] = inputs["query"]
        settings = CampusSettings.model_validate({**existing.model_dump(), **inputs})
        update_settings(workspace, settings)
        return settings.model_dump(exclude={"configuration", "paused"})

    @app.get("/api/reports")
    async def reports(workspace: Path = Depends(require_workspace)):
        names = _report_names(workspace)
        result = read_status(workspace)
        active = jobs.get(workspace)
        waiting = pending.get(workspace)
        running, queued = active is not None, waiting is not None
        status = result.get("status")
        if not (running or queued) and status in {"running", "queued"}:
            outcome = queue_store.outcome(workspace.name, result.get("filename", ""))
            if outcome:
                result.update(outcome)
            status = result["status"] if outcome else "interrupted"
        active_job = active[0] if active else waiting
        automatic = bool(active_job.daily) if active_job else result.get("automatic", False)
        response = {"running": running, "queued": queued, "status": status, "reports": names,
                    "configured": (workspace / "settings.json").is_file(),
                    "automatic": automatic,
                    "run_report": active_job.filename if active_job and active_job.filename in names else None,
                    "schedule": schedule_status(workspace)}
        if queued:
            response["queue_position"] = list(pending).index(workspace) + 1
        filename = active_job.filename if active_job else result.get("filename")
        if isinstance(filename, str) and REPORT_NAME.fullmatch(filename):
            progress = read_progress(workspace / "output" / filename) if not queued else {}
            response["search"] = {**progress, "id": filename, "status": status,
                                  "phase": progress.get("phase", "search"), "started_at": result.get("started_at"),
                                  "finished_at": result.get("finished_at"), "queue_position": response.get("queue_position"),
                                  "automatic": automatic,
                                  "report_ready": filename in names, "report_url": "/reports/" + filename,
                                  "reason": result.get("reason"), "evidence_ready": result.get("evidence_ready")}
        if model_queue:
            response["model_queue"] = await run_in_threadpool(model_queue.status)
        return response

    @app.post("/api/run", status_code=202)
    async def run_search(run: RunRequest | None = None, hours: int | None = Query(None, ge=1, le=8760),
                         workspace: Path = Depends(require_workspace)):
        run = run or RunRequest()
        if workspace in jobs or workspace in pending:
            raise HTTPException(409, "你的检索正在运行或排队")
        if len(pending) >= SEARCH_PENDING:
            raise HTTPException(429, "当前检索较多，请稍后再试")
        if not run.demo and not (workspace / "settings.json").is_file():
            raise HTTPException(409, "请先保存个人检索设置")
        if not run.demo:
            try:
                require_discovery_source(Config.from_dict(get_config(workspace)))
            except ValueError as exc:
                raise HTTPException(400, str(exc)) from None
        filename = _report_filename(campus_schedule.campus_now(), demo=run.demo)
        try:
            state = enqueue(workspace, SearchJob(settings=_settings(workspace), filename=filename, demo=run.demo, hours=hours))
        except sqlite3.Error:
            raise HTTPException(503, "检索队列暂时无法保存，请稍后重试") from None
        return {"status": state, "task_id": filename}

    def private_report(filename: str, workspace: Path, *, framed: bool, owner: bool = False):
        path = workspace / "output" / filename
        if (not REPORT_NAME.fullmatch(filename) or path.parent.is_symlink()
                or path.is_symlink() or not path.is_file()):
            raise HTTPException(404, "未找到日报")
        if owner and not filename.endswith("-demo.html"):
            with account_output(path.parent):
                if run_id := report_evidence_id(filename):
                    html = path.read_text(encoding="utf-8")
                    html, feedback = attach_controls(html, path, None, campus_run_id=run_id)
                    if feedback:
                        html, headers = protect_report(html, _language(workspace), feedback=True)
                        policy = headers["Content-Security-Policy"]
                        headers["Content-Security-Policy"] = "sandbox allow-scripts allow-same-origin allow-popups " \
                            "allow-popups-to-escape-sandbox; " + policy.replace("img-src 'self' data: https:", "img-src data:")
                        if not framed:
                            headers["Content-Security-Policy"] = headers["Content-Security-Policy"].replace(
                                "frame-ancestors 'self'", "frame-ancestors 'none'")
                        headers["X-Frame-Options"] = "SAMEORIGIN" if framed else "DENY"
                        return HTMLResponse(html, headers=headers)
        return FileResponse(path, media_type="text/html", headers={
            "Content-Security-Policy": "sandbox allow-scripts allow-popups allow-popups-to-escape-sandbox; "
                                       "default-src 'none'; script-src 'unsafe-inline'; "
                                       "style-src 'unsafe-inline'; img-src data:; frame-ancestors "
                                       + ("'self'" if framed else "'none'"),
            "X-Frame-Options": "SAMEORIGIN" if framed else "DENY",
        })

    @app.get("/api/report-sharing")
    def share_status(workspace: Path = Depends(require_workspace)):
        current = invites.current(workspace.name)
        if not current:
            return {"active": False}
        code, profile = current
        return share_details(code, profile) if code else {"active": True, "legacy": True}

    def share_details(code: str, profile: str | None):
        subject = next((preset["label"] for preset in presets.values() if preset["config"]["profile"] == profile),
                       profile or "研究动态")
        link = f"{origin}/share#invite={code}"
        message = (f"点击链接即可在校园网查看「{subject}」科研日报。\n"
                   f"{link}\n\n"
                   "本服务由 NeuroDaily（神通寰宇）项目提供。\n"
                   f"GitHub：{PROJECT_REPOSITORY}\n"
                   f"项目主页：{PROJECT_HOME}")
        return {"active": True, "code": code, "url": link, "message": message}

    @app.post("/api/report-sharing", status_code=201)
    def share_create(workspace: Path = Depends(require_workspace)):
        latest = next((name for name in _report_names(workspace) if can_share(name, workspace)), None)
        profile = (report_profile(workspace / "output" / latest) if latest else None) or get_config(workspace)["profile"]
        return share_details(invites.rotate(workspace.name, profile), profile)

    @app.delete("/api/report-sharing")
    def share_revoke(workspace: Path = Depends(require_workspace)):
        invites.revoke(workspace.name)
        return {"active": False}

    def shared_workspace(request: Request) -> tuple[Path, str | None] | None:
        digest = share_sessions.read(request.cookies.get(share_cookie, ""))
        invitation = invites.lookup(digest) if digest else None
        if not invitation:
            return None
        key, profile = invitation
        if not WORKSPACE_NAME.fullmatch(key):
            return None
        path = data_dir / key
        return (path, profile) if path.is_dir() and not path.is_symlink() else None

    def share_page(*, error="", files=None, status=200):
        headers = {"Content-Security-Policy": "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; "
                   "object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
                   "Referrer-Policy": "no-referrer"}
        return HTMLResponse(TEMPLATES.get_template("campus_share.html.j2").render(error=error, reports=files),
                            status_code=status, headers=headers)

    @app.get("/share", response_class=HTMLResponse)
    async def share_landing():
        return share_page()

    @app.post("/share/open")
    async def share_open(request: Request):
        try:
            values = parse_qs((await request.body()).decode(), max_num_fields=2)
            code = values.get("code", [""])[0].strip()
        except (UnicodeDecodeError, ValueError):
            values = {}
            code = ""
        digest = invite_digest(code)
        invitation = await run_in_threadpool(invites.lookup, digest) if digest else None
        if not invitation:
            return share_page(error="邀请码不正确，或已被撤销。", status=403)
        owner, profile = invitation
        share_sessions.read(request.cookies.get(share_cookie, ""), consume=True)
        destination = "/share/reports"
        if values.get("latest") == ["1"] and WORKSPACE_NAME.fullmatch(owner):
            workspace = data_dir / owner
            if workspace.is_dir() and not workspace.is_symlink():
                latest = next((name for name in _report_names(workspace) if can_share(name, workspace, profile)), None)
                if latest:
                    destination += "/" + latest
        response = RedirectResponse(destination, status_code=303)
        response.set_cookie(share_cookie, share_sessions.issue(digest), max_age=share_sessions.ttl,
                            secure=https, httponly=True, samesite="lax")
        return response

    @app.post("/share/close")
    async def share_close(request: Request):
        share_sessions.read(request.cookies.get(share_cookie, ""), consume=True)
        response = RedirectResponse("/share", status_code=303)
        response.delete_cookie(share_cookie, secure=https, httponly=True, samesite="lax")
        return response

    def can_share(filename: str, workspace: Path, profile: str | None = None) -> bool:
        if not REPORT_NAME.fullmatch(filename) or filename.endswith("-demo.html"):
            return False
        if (active := jobs.get(workspace)) and active[0].filename == filename:
            return False
        path = workspace / "output" / filename
        return (report_state(path) in {"final", "legacy"}
                and (not profile or report_profile(path) in {None, profile}))

    @app.get("/share/reports", response_class=HTMLResponse)
    async def share_reports(request: Request):
        invitation = await run_in_threadpool(shared_workspace, request)
        if invitation is None:
            return RedirectResponse("/share", status_code=303)
        workspace, profile = invitation
        files = [{"filename": name, "time": _report_time(name).strftime("%Y-%m-%d %H:%M")}
                 for name in _report_names(workspace) if can_share(name, workspace, profile)]
        return share_page(files=files)

    @app.get("/share/reports/{filename}")
    async def share_report(filename: str, request: Request):
        invitation = await run_in_threadpool(shared_workspace, request)
        if invitation is None or not can_share(filename, *invitation):
            raise HTTPException(404, "未找到共享日报")
        return private_report(filename, invitation[0], framed=False)

    @app.get("/reports/{filename}")
    async def report(filename: str, ui: bool = False, workspace: Path = Depends(require_workspace)):
        return await run_in_threadpool(private_report, filename, workspace, framed=ui, owner=True)

    @app.get("/report/latest", response_class=HTMLResponse)
    async def report_latest(request: Request, ui: bool = False):
        workspace = workspace_for(request)
        if workspace is None:
            return RedirectResponse("/", status_code=303)
        if names := _report_names(workspace):
            return await run_in_threadpool(private_report, names[0], workspace, framed=ui, owner=True)
        return _workspace_page(render_empty_dashboard(), _language(workspace), framed=True)

    return app


def serve_campus(args) -> int:
    import uvicorn

    from .file_lock import file_lock
    from .workspace_service import ListenerUnavailable, reserve_listeners

    invited = os.environ.get("NEURODAILY_JACCOUNT_ALLOWED_ACCOUNTS")
    allowed = None if invited is None else frozenset(account.strip().casefold() for account in invited.split(","))
    root = Path(args.data_dir)
    try:
        auth = os.environ.get("NEURODAILY_CAMPUS_AUTH", "jaccount")
        if auth not in {"local", "jaccount"}:
            raise ValueError("NEURODAILY_CAMPUS_AUTH 应为 local 或 jaccount")
        app = create_campus_app(root, os.environ.get("NEURODAILY_CAMPUS_ORIGIN", ""),
                                os.environ.get("NEURODAILY_JACCOUNT_CLIENT_ID", ""),
                                os.environ.get("NEURODAILY_JACCOUNT_CLIENT_SECRET", ""),
                                allowed_accounts=allowed, local_auth=auth == "local",
                                sandbox=os.environ.get("NEURODAILY_CAMPUS_SANDBOX") == "bwrap")
        with (reserve_listeners("127.0.0.1", args.port) as listeners,
              file_lock(root.expanduser().resolve() / ".campus.lock", blocking=False) as acquired):
            if not acquired:
                raise ValueError("已有校园版服务在使用这个数据目录")
            server = uvicorn.Server(uvicorn.Config(app, access_log=False, proxy_headers=False))
            server.run(sockets=listeners)
            return 0 if server.started else 1
    except (ValueError, OSError, ListenerUnavailable) as exc:
        print(f"[neurodaily] {exc}", file=sys.stderr)
        return 1
