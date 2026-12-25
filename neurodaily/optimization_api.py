"""HTTP surface for the Advanced Search optimisation workbench."""
from __future__ import annotations

from collections.abc import Callable
from datetime import date as CalendarDate
from threading import Event

from fastapi import APIRouter, Depends, HTTPException, Query
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field, StrictBool
from starlette.responses import JSONResponse

from .optimization import DEFAULT_ONLINE_REQUESTS, DEFAULT_ONLINE_SECONDS, LOG, Optimizer
from .optimization_store import Conflict
from .web_security import RowId


class RequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class Message(RequestBody):
    text: str = Field(min_length=1, max_length=4000)
    conversation_id: str | None = Field(default=None, min_length=1, max_length=64)
    rounds: int = Field(default=4, ge=1, le=6)
    max_sources: int = Field(default=10, ge=1, le=14)
    focus_sources: list[str] = Field(default_factory=list, max_length=8)
    allow_tradeoffs: StrictBool = False
    online_requests: int = Field(default=DEFAULT_ONLINE_REQUESTS, ge=1, le=600)
    online_seconds: int = Field(default=DEFAULT_ONLINE_SECONDS, ge=1, le=900)
    model_max_tokens: int | None = Field(default=None, strict=True, ge=1)
    use_report_feedback: StrictBool = True
    expected_base_version: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    expected_plan_fingerprint: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")
    history_run_id: RowId | None = None
    source: str | None = Field(default=None, min_length=1, max_length=160)
    record: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class Label(RequestBody):
    ids: list[str] = Field(min_length=1, max_length=12)
    relevant: StrictBool
    date: CalendarDate | None = None


class Decision(RequestBody):
    candidate_id: str | None = Field(default=None, max_length=64)


def router(optimizer: Optimizer | None = None, *, dependency=None):
    if dependency is None:
        def local_optimizer():
            return optimizer
        dependency = local_optimizer

    api = APIRouter(prefix="/api/optimization")

    def response(operation: Callable, *, headers=None):
        try:
            result = operation()
        except LookupError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from None
        except Conflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from None
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        return JSONResponse(result, headers={"Cache-Control": "no-store", **(headers or {})})

    @api.get("")
    def state(conversation_id: str | None = None, history_run_id: RowId | None = None,
              engine: Optimizer = Depends(dependency)):
        return response(lambda: engine.state(conversation_id, history_run_id))

    @api.get("/status")
    def status(conversation_id: str | None = None, engine: Optimizer = Depends(dependency)):
        return response(lambda: engine.status(conversation_id))

    @api.post("/conversations")
    def start_conversation(engine: Optimizer = Depends(dependency)):
        def operation():
            scope, cfg = engine.current()
            key = engine.store.conversation(scope, cfg.profile, new=True)
            return engine.state(key)

        return response(operation)

    @api.post("/messages")
    def send_message(payload: Message, engine: Optimizer = Depends(dependency)):
        def operation():
            record = engine.launch(**payload.model_dump())
            return engine.state(record["conversation_id"])

        return response(operation)

    @api.post("/plan")
    def plan(payload: Message, engine: Optimizer = Depends(dependency)):
        return response(lambda: engine.plan(**payload.model_dump()))

    @api.post("/labels")
    def labels(payload: Label, engine: Optimizer = Depends(dependency)):
        def operation():
            ids = [identifier.strip() for identifier in payload.ids]
            if any(not identifier or len(identifier) > 500 or any(ord(c) < 32 for c in identifier)
                   for identifier in ids):
                raise ValueError("Invalid record identifiers")
            scope, _ = engine.current()
            engine.store.label(scope, ids, payload.relevant, payload.date.isoformat() if payload.date else None)
            return {"ok": True, "labels": engine.store.labels(scope)}

        return response(operation)

    @api.post("/runs/{run_id}/{action}")
    def decide(run_id: str, action: str, payload: Decision | None = None, engine: Optimizer = Depends(dependency)):
        def operation():
            if action not in {"accept", "apply-draft", "reject", "resume", "reassess", "cancel", "rollback"}:
                raise LookupError("Unknown optimisation action")
            updated = engine.command(run_id, action, payload.candidate_id if payload else None)
            return engine.state(updated["conversation_id"])

        return response(operation)

    @api.get("/runs/{run_id}/trials/{draft_id}/records")
    def trial_records(run_id: str, draft_id: str, phase: Literal["development", "holdout"],
                      direction: Literal["added", "lost", "needed"], offset: int = Query(0, ge=0),
                      limit: int = Query(24, ge=1, le=50), engine: Optimizer = Depends(dependency)):
        return response(lambda: engine.trial_records(run_id, draft_id, phase, direction, offset, limit))

    @api.get("/runs/{run_id}/candidates/{candidate_id}/export")
    def export_candidate(run_id: str, candidate_id: str, engine: Optimizer = Depends(dependency)):
        return response(lambda: engine.export_candidate(run_id, candidate_id), headers={
            "Content-Disposition": 'attachment; filename="neurodaily-optimization.config.json"',
        })

    return api


def worker(optimizer: Optimizer, stop: Event):
    while not stop.is_set():
        try:
            if optimizer.store.path.exists():
                optimizer.tick(stop)
        except Exception as exc:
            LOG.warning("Could not read the search optimisation queue (%s)", type(exc).__name__)
        stop.wait(0.8)
