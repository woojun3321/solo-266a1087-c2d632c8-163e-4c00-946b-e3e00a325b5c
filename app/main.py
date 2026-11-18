"""FastAPI application: task lifecycle, progress, package download."""

from __future__ import annotations

import sqlite3
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse

from . import __version__
from .arrivals import ArrivalMonitor
from .collector import Collector
from .config import Settings
from .models import (
    ArrivalRegisterRequest,
    ArrivalView,
    ErrorResponse,
    StartTaskRequest,
    TaskState,
    TaskView,
)
from .store import utcnow


def _view(row, base_url: str, package_ok: bool) -> TaskView:
    percent = 0.0
    if row["expected_size"]:
        percent = round(min(100.0, row["downloaded_bytes"] * 100.0 / row["expected_size"]), 2)
    if row["state"] == "completed":
        percent = 100.0
    download_url = None
    if row["state"] == "completed" and package_ok:
        download_url = f"{base_url}/tasks/{row['id']}/package"
    return TaskView(
        id=row["id"],
        station=row["station"],
        date=row["date"],
        state=TaskState(row["state"]),
        source_url=row["source_url"],
        source_revision=row["source_revision"],
        source_etag=row["source_etag"],
        expected_size=row["expected_size"],
        expected_sha256=row["expected_sha256"],
        downloaded_bytes=row["downloaded_bytes"],
        total_bytes=row["expected_size"],
        percent=percent,
        verified_size=row["verified_size"],
        verified_sha256=row["verified_sha256"],
        error=row["error"],
        attempts=row["attempts"],
        resyncs=row["resyncs"],
        generation=row["generation"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        completed_at=row["completed_at"],
        download_url=download_url,
    )


def create_app(settings: Settings | None = None, collector: Collector | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    collector = collector or Collector(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await collector.startup()
        app.state.collector = collector
        # Arrival monitoring is an explicit operator action: the service does
        # not touch watches on start, so a restart preserves them exactly.
        app.state.arrivals = collector.arrivals
        try:
            yield
        finally:
            await collector.shutdown()

    app = FastAPI(
        title="Observation Archive Collector",
        version=__version__,
        description=(
            "Collects station/date observation archives from a directory-driven source "
            "with resumable, verified transfers."
        ),
        lifespan=lifespan,
    )

    def row_or_404(task_id: str):
        try:
            return collector.get_row(task_id)
        except KeyError:
            raise HTTPException(404, detail="task not found")

    def package_ready(row) -> bool:
        path = row["package_path"]
        return bool(
            row["state"] == "completed"
            and path
            and Path(path).is_file()
            and row["verified_size"] == row["expected_size"] is not None
            and row["verified_sha256"] == row["expected_sha256"]
        )

    def monitor() -> ArrivalMonitor:
        return collector.arrivals

    def view(row, request: Request) -> TaskView:
        base = str(request.base_url).rstrip("/")
        return _view(row, base, package_ready(row))

    def conflict(result: dict[str, str], action: str) -> HTTPException:
        state = result.get("state")
        if state == "completed":
            return HTTPException(409, detail=f"task already completed; cannot {action}")
        if state == "failed":
            return HTTPException(409, detail=f"task failed: {result.get('detail')}")
        return HTTPException(409, detail=f"cannot {action}: {result.get('detail')}")

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"ok": True, "version": __version__}

    @app.post("/tasks", response_model=TaskView, status_code=201)
    async def create_task(body: StartTaskRequest, request: Request):
        existing = collector.store.find(body.station, body.date)
        if existing is not None:
            return view(existing, request)
        try:
            collector.create_task(uuid.uuid4().hex, body.station, body.date)
        except sqlite3.IntegrityError:
            # A concurrent request created the same station/date first.
            existing = collector.store.find(body.station, body.date)
            if existing is None:
                raise
            return view(existing, request)
        row = collector.store.find(body.station, body.date)
        return view(row, request)

    @app.get("/tasks", response_model=list[TaskView])
    async def list_tasks(request: Request, state: TaskState | None = None):
        return [view(row, request) for row in collector.store.list(state.value if state else None)]

    @app.get("/tasks/{task_id}", response_model=TaskView, responses={404: {"model": ErrorResponse}})
    async def get_task(task_id: str, request: Request):
        return view(row_or_404(task_id), request)

    @app.post(
        "/tasks/{task_id}/start",
        response_model=TaskView,
        responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
    )
    async def start_task(task_id: str, request: Request):
        row_or_404(task_id)
        result = await collector.start(task_id)
        if result["state"] not in {"running", "completed"}:
            raise conflict(result, "start")
        return view(collector.store.get(task_id), request)

    @app.post("/tasks/{task_id}/pause", response_model=TaskView, responses={404: {"model": ErrorResponse}})
    async def pause_task(task_id: str, request: Request):
        row_or_404(task_id)
        result = await collector.pause(task_id)
        if result["state"] == "failed":
            raise conflict(result, "pause")
        return view(collector.store.get(task_id), request)

    @app.post("/tasks/{task_id}/resume", response_model=TaskView, responses={404: {"model": ErrorResponse}})
    async def resume_task(task_id: str, request: Request):
        row_or_404(task_id)
        result = await collector.start(task_id)
        if result["state"] not in {"running", "completed"}:
            raise conflict(result, "resume")
        return view(collector.store.get(task_id), request)

    @app.post("/tasks/{task_id}/refresh", response_model=TaskView, responses={404: {"model": ErrorResponse}})
    async def refresh_task(task_id: str, request: Request):
        row_or_404(task_id)
        result = await collector.refresh(task_id)
        if result["state"] not in {"running", "completed"}:
            raise conflict(result, "refresh")
        return view(collector.store.get(task_id), request)

    @app.get("/tasks/{task_id}/events")
    async def task_events(task_id: str):
        row_or_404(task_id)
        return [
            {"seq": row["seq"], "at": row["at"], "event": row["event"], "detail": row["detail"]}
            for row in collector.store.events(task_id)
        ]

    @app.get(
        "/tasks/{task_id}/package",
        responses={404: {"model": ErrorResponse}, 409: {"model": ErrorResponse}},
    )
    async def download_package(task_id: str):
        row = row_or_404(task_id)
        if row["state"] != "completed":
            raise HTTPException(409, detail=f"task is {row['state']}; no package available")
        if not package_ready(row):
            raise HTTPException(409, detail="package missing or failed verification")
        if not Path(row["package_path"]).is_file():
            raise HTTPException(409, detail="package file is gone; refresh the task")
        filename = f"{row['station']}-{row['date']}.tar.gz"
        return FileResponse(
            row["package_path"],
            media_type="application/gzip",
            filename=filename,
            headers={
                "Digest": f"sha-256={row['verified_sha256']}",
                "ETag": f'"{row["verified_sha256"]}"',
            },
        )

    @app.get(
        "/arrivals",
        response_model=list[ArrivalView],
        description=(
            "Registered station-day watches with their current delivery status. "
            "Registration alone never contacts the source."
        ),
    )
    async def list_arrivals():
        return monitor().views()

    @app.post(
        "/arrivals",
        response_model=ArrivalView,
        status_code=201,
        responses={200: {"model": ArrivalView}},
        description=(
            "Register (or re-register) a station number, date and expected time. "
            "201 on first registration, 200 when only the due time changed. "
            "Existing confirmed versions and check state are preserved."
        ),
    )
    async def register_arrival(body: ArrivalRegisterRequest):
        view, created = monitor().register(body.station, body.date, body.due_at)
        return JSONResponse(
            status_code=201 if created else 200,
            content=view.model_dump(mode="json"),
        )

    @app.get(
        "/arrivals/{station}/{date}",
        response_model=ArrivalView,
        responses={404: {"model": ErrorResponse}},
    )
    async def get_arrival(station: str, date: str):
        try:
            return monitor().view(station, date)
        except KeyError:
            raise HTTPException(404, detail="arrival watch not found")

    @app.post(
        "/arrivals/{station}/{date}/check",
        response_model=ArrivalView,
        responses={404: {"model": ErrorResponse}},
        description=(
            "Re-read the source directory for this watch and return the refreshed "
            "status. A 404 marks not-arrived (or withdrawn if a version was already "
            "confirmed); timeouts and 5xx mark unverifiable without erasing the "
            "confirmed version."
        ),
    )
    async def check_arrival(station: str, date: str):
        try:
            view, _seq = await monitor().check(station, date)
        except KeyError:
            raise HTTPException(404, detail="arrival watch not found")
        return view

    @app.post("/arrivals/check", response_model=list[ArrivalView])
    async def check_all_arrivals():
        await monitor().check_all()
        return monitor().views()

    @app.get("/")
    async def index(request: Request):
        base = str(request.base_url).rstrip("/")
        return {
            "service": "observation-archive-collector",
            "version": __version__,
            "source": settings.source_base_url,
            "demo": f"{base}/docs#/default/create_task_tasks_post",
            "endpoints": [
                "POST /tasks {station,date}",
                "GET /tasks",
                "GET /tasks/{id}",
                "POST /tasks/{id}/start",
                "POST /tasks/{id}/pause",
                "POST /tasks/{id}/resume",
                "POST /tasks/{id}/refresh",
                "GET /tasks/{id}/events",
                "GET /tasks/{id}/package",
                "POST /arrivals {station,date,due_at}",
                "GET /arrivals",
                "GET /arrivals/{station}/{date}",
                "POST /arrivals/{station}/{date}/check",
                "POST /arrivals/check",
            ],
        }

    app.state.settings = settings
    app.state.started_at = utcnow()
    return app


app = create_app()
