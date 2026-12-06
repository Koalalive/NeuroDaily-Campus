"""Daily search timing for campus accounts."""

from datetime import date, datetime, timedelta, timezone
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .desktop_schedule import RETRY_DELAY, scheduled_time


CAMPUS_TZ = timezone(timedelta(hours=8))
POLL_SECONDS = 5
MAX_DAILY_ATTEMPTS = 2
CATCHUP_HOURS = 6


class DailySettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    hour: int = Field(default=8, ge=0, le=23, strict=True)
    minute: int = Field(default=0, ge=0, le=59, strict=True)


class DailyRun(BaseModel):
    day: date
    filename: str
    state: Literal["pending", "completed", "partial", "failed"] = "pending"
    attempts: int = Field(default=0, ge=0)
    finished_at: AwareDatetime | None = None
    reason: str | None = None


def campus_now() -> datetime:
    return datetime.now(CAMPUS_TZ)


def next_run(settings: DailySettings, last_run: DailyRun | None, current: datetime) -> datetime | None:
    slot = next_slot(settings, last_run, current)
    return slot[0] if slot else None


def can_catch_up(day: date, current: datetime) -> bool:
    return day == current.date() or (
        day == current.date() - timedelta(days=1) and current.hour < CATCHUP_HOURS
    )


def next_slot(settings: DailySettings, last_run: DailyRun | None, current: datetime) -> tuple[datetime, date] | None:
    clock_time = scheduled_time(settings.model_dump())
    if clock_time is None:
        return None
    due = datetime.combine(current.date(), clock_time, tzinfo=CAMPUS_TZ)
    if last_run is None:
        return due, current.date()
    terminal = last_run.state in {"completed", "partial"} or last_run.attempts >= MAX_DAILY_ATTEMPTS
    if last_run.day != current.date():
        if not terminal and can_catch_up(last_run.day, current) and current < due:
            retry = datetime.combine(last_run.day, clock_time, tzinfo=CAMPUS_TZ)
            if last_run.finished_at:
                retry = max(retry, last_run.finished_at + RETRY_DELAY)
            if retry < min(due, due.replace(hour=CATCHUP_HOURS, minute=0)):
                return retry, last_run.day
        return due, current.date()
    tomorrow = due + timedelta(days=1)
    if terminal:
        return tomorrow, tomorrow.date()
    if last_run.state == "failed" and last_run.finished_at is not None:
        retry = max(due, last_run.finished_at + RETRY_DELAY)
        return (retry, current.date()) if retry.date() == current.date() else (tomorrow, tomorrow.date())
    return due, current.date()
