"""Daily search timing for campus accounts."""

from datetime import date, datetime, timedelta, timezone
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from .desktop_schedule import RETRY_DELAY, scheduled_time


CAMPUS_TZ = timezone(timedelta(hours=8))
POLL_SECONDS = 5
MAX_DAILY_ATTEMPTS = 2


class DailySettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    hour: int = Field(default=8, ge=0, le=23, strict=True)
    minute: int = Field(default=0, ge=0, le=59, strict=True)


class DailyRun(BaseModel):
    day: date
    filename: str
    state: Literal["pending", "completed", "failed"] = "pending"
    attempts: int = Field(default=0, ge=0)
    finished_at: AwareDatetime | None = None


def campus_now() -> datetime:
    return datetime.now(CAMPUS_TZ)


def next_run(settings: DailySettings, last_run: DailyRun | None, current: datetime) -> datetime | None:
    clock_time = scheduled_time(settings.model_dump())
    if clock_time is None:
        return None
    due = datetime.combine(current.date(), clock_time, tzinfo=CAMPUS_TZ)
    if last_run is None or last_run.day != current.date():
        return due
    if last_run.state == "completed" or last_run.attempts >= MAX_DAILY_ATTEMPTS:
        return due + timedelta(days=1)
    if last_run.state == "failed" and last_run.finished_at is not None:
        retry = max(due, last_run.finished_at + RETRY_DELAY)
        return retry if retry.date() == current.date() else due + timedelta(days=1)
    return due
