from __future__ import annotations

import hashlib
import re
from datetime import date as date_type
from datetime import datetime, time as time_type
from enum import StrEnum

from pydantic import BaseModel, Field, field_validator, model_validator

STATION_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
DUE_TIME_RE = re.compile(r"^\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?$")


def valid_date(value: str) -> str:
    try:
        date_type.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("date must be a real calendar date in YYYY-MM-DD form")
    if len(value) != 10:
        raise ValueError("date must be YYYY-MM-DD")
    return value


class TaskState(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"


class StartTaskRequest(BaseModel):
    station: str = Field(..., examples=["54511"])
    date: str = Field(..., examples=["2026-11-17"])

    @field_validator("station")
    @classmethod
    def valid_station(cls, value: str) -> str:
        if not STATION_RE.fullmatch(value):
            raise ValueError("station must match [A-Za-z0-9_-]{1,32}")
        return value

    @field_validator("date")
    @classmethod
    def valid_date_value(cls, value: str) -> str:
        return valid_date(value)


class CatalogEntry(BaseModel):
    """The source directory entry is the sole authority for size and digest."""

    station: str
    date: str
    url: str
    size: int = Field(..., ge=0)
    sha256: str
    etag: str
    revision: str | None = None
    updated_at: str | None = None

    @field_validator("sha256")
    @classmethod
    def valid_sha256(cls, value: str) -> str:
        if not SHA256_RE.fullmatch(value):
            raise ValueError("sha256 must be 64 hexadecimal characters")
        return value.lower()

    @field_validator("etag")
    @classmethod
    def strong_etag(cls, value: str) -> str:
        if not value or value.startswith("W/") or not value.startswith('"') or not value.endswith('"'):
            raise ValueError("source must provide a strong ETag")
        return value


class TaskView(BaseModel):
    id: str
    station: str
    date: str
    state: TaskState
    source_url: str | None = None
    source_revision: str | None = None
    source_etag: str | None = None
    expected_size: int | None = None
    expected_sha256: str | None = None
    downloaded_bytes: int = 0
    total_bytes: int | None = None
    percent: float = 0.0
    verified_size: int | None = None
    verified_sha256: str | None = None
    error: str | None = None
    attempts: int = 0
    resyncs: int = 0
    generation: int = 0
    created_at: str
    updated_at: str
    completed_at: str | None = None
    download_url: str | None = None


class ErrorResponse(BaseModel):
    detail: str
    state: str | None = None


class ArrivalStatus(StrEnum):
    """Where a station-day observation package stands relative to its due time.

    ``overdue`` is reported separately as a boolean derived at read time, so it
    updates as the clock advances without rewriting the stored status.
    """

    UNCHECKED = "unchecked"
    NOT_ARRIVED = "not_arrived"
    UNVERIFIABLE = "unverifiable"
    WITHDRAWN = "withdrawn"
    PENDING_DELIVERY = "pending_delivery"
    READY = "ready"


class SourceStatus(StrEnum):
    """Raw outcome of the most recently applied directory check."""

    UNCHECKED = "unchecked"
    NOT_ARRIVED = "not_arrived"
    PRESENT = "present"
    WITHDRAWN = "withdrawn"
    UNVERIFIABLE = "unverifiable"


class ArrivalRegisterRequest(BaseModel):
    station: str = Field(..., examples=["54511"])
    date: str = Field(..., examples=["2026-11-17"])
    due_at: str = Field(
        ...,
        examples=["08:00"],
        description="Expected arrival time, HH:MM[:SS] in the service timezone",
    )

    @field_validator("station")
    @classmethod
    def valid_station(cls, value: str) -> str:
        if not STATION_RE.fullmatch(value):
            raise ValueError("station must match [A-Za-z0-9_-]{1,32}")
        return value

    @field_validator("date")
    @classmethod
    def valid_date_value(cls, value: str) -> str:
        return valid_date(value)

    @model_validator(mode="after")
    def valid_due_time(self) -> "ArrivalRegisterRequest":
        self.due_at = parse_due_time(self.due_at)
        return self


class ArrivalView(BaseModel):
    station: str
    date: str
    due_at: str
    created_at: str
    updated_at: str
    status: ArrivalStatus
    overdue: bool
    source_status: SourceStatus
    last_checked_at: str | None = None
    last_error: str | None = None
    confirmed_sha256: str | None = None
    confirmed_size: int | None = None
    confirmed_etag: str | None = None
    confirmed_revision: str | None = None
    confirmed_url: str | None = None
    confirmed_at: str | None = None
    task_id: str | None = None
    task_state: TaskState | None = None
    collected: bool = False
    digest_matches: bool = False


def parse_due_time(value: str) -> str:
    """Normalise ``HH:MM[:SS[.ffffff]]`` to ``HH:MM:SS`` with second precision."""
    if not isinstance(value, str) or not DUE_TIME_RE.fullmatch(value):
        raise ValueError("due_at must be HH:MM or HH:MM:SS")
    try:
        parsed = time_type.fromisoformat(value)
    except ValueError:
        raise ValueError("due_at must be a real wall-clock time")
    return parsed.replace(microsecond=0).isoformat()


def due_instant(date: str, due_at: str, tz) -> datetime:
    """The instant a date's wall-clock ``due_at`` falls on in ``tz``."""
    return datetime.combine(
        date_type.fromisoformat(date), time_type.fromisoformat(due_at), tzinfo=tz
    )


def sha256_file(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()
