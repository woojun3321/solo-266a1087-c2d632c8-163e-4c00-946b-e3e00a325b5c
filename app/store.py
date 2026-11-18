from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    station TEXT NOT NULL,
    date TEXT NOT NULL,
    state TEXT NOT NULL,
    source_url TEXT,
    source_revision TEXT,
    source_etag TEXT,
    expected_size INTEGER,
    expected_sha256 TEXT,
    downloaded_bytes INTEGER NOT NULL DEFAULT 0,
    part_path TEXT,
    package_path TEXT,
    verified_size INTEGER,
    verified_sha256 TEXT,
    error TEXT,
    attempts INTEGER NOT NULL DEFAULT 0,
    resyncs INTEGER NOT NULL DEFAULT 0,
    generation INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    completed_at TEXT,
    UNIQUE (station, date)
);

CREATE TABLE IF NOT EXISTS task_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    at TEXT NOT NULL,
    event TEXT NOT NULL,
    detail TEXT
);

CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, seq);

CREATE TABLE IF NOT EXISTS arrivals (
    station TEXT NOT NULL,
    date TEXT NOT NULL,
    due_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    source_status TEXT NOT NULL DEFAULT 'unchecked',
    check_seq INTEGER NOT NULL DEFAULT 0,
    applied_seq INTEGER NOT NULL DEFAULT 0,
    last_checked_at TEXT,
    last_error TEXT,
    confirmed_sha256 TEXT,
    confirmed_size INTEGER,
    confirmed_etag TEXT,
    confirmed_revision TEXT,
    confirmed_url TEXT,
    confirmed_at TEXT,
    PRIMARY KEY (station, date)
);
"""


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Store:
    """SQLite persistence with one connection per thread.

    The API and the download workers touch tasks concurrently.  Every mutation is
    guarded by a compare-and-set on (state, attempt) so a response that arrives
    after a pause/cancel can never move the task forward.
    """

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._local = threading.local()
        with self.connection() as conn:
            conn.executescript(SCHEMA)
            conn.execute("PRAGMA journal_mode=WAL")

    def connection(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            conn.execute("PRAGMA busy_timeout=30000")
            conn.execute("PRAGMA synchronous=NORMAL")
            self._local.conn = conn
        return conn

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        conn = self.connection()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    def close(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    # -- queries ---------------------------------------------------------
    def get(self, task_id: str) -> sqlite3.Row | None:
        return self.connection().execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()

    def find(self, station: str, date: str) -> sqlite3.Row | None:
        return (
            self.connection()
            .execute("SELECT * FROM tasks WHERE station=? AND date=?", (station, date))
            .fetchone()
        )

    def list(self, state: str | None = None) -> list[sqlite3.Row]:
        if state is None:
            return self.connection().execute("SELECT * FROM tasks ORDER BY created_at DESC").fetchall()
        return (
            self.connection()
            .execute("SELECT * FROM tasks WHERE state=? ORDER BY created_at DESC", (state,))
            .fetchall()
        )

    # -- mutations -------------------------------------------------------
    def insert_task(self, task_id: str, station: str, date: str) -> None:
        now = utcnow()
        with self.transaction() as conn:
            conn.execute(
                "INSERT INTO tasks (id, station, date, state, created_at, updated_at) "
                "VALUES (?, ?, ?, 'queued', ?, ?)",
                (task_id, station, date, now, now),
            )
            self._event(conn, task_id, "queued", f"{station}/{date}", now)

    def update(self, task_id: str, **fields: Any) -> bool:
        if not fields:
            return False
        fields["updated_at"] = utcnow()
        assignments = ", ".join(f"{name}=?" for name in fields)
        values = list(fields.values()) + [task_id]
        with self.transaction() as conn:
            cur = conn.execute(f"UPDATE tasks SET {assignments} WHERE id=?", values)
            return cur.rowcount == 1

    def update_guarded(self, task_id: str, generation: int, **fields: Any) -> bool:
        """Worker-side mutation, valid only for the live generation.

        Pausing bumps ``generation`` before the HTTP request returns, so no
        chunk or metadata write from a stale response can ever be committed
        after the pause is acknowledged.
        """
        if not fields:
            return False
        fields["updated_at"] = utcnow()
        assignments = ", ".join(f"{name}=?" for name in fields)
        values = list(fields.values()) + [task_id, generation]
        with self.transaction() as conn:
            cur = conn.execute(
                f"UPDATE tasks SET {assignments} "
                "WHERE id=? AND state='running' AND generation=?",
                values,
            )
            return cur.rowcount == 1

    def cas_state(
        self,
        task_id: str,
        expected_state: str | tuple[str, ...],
        new_state: str,
        *,
        expected_generation: int | None = None,
        **fields: Any,
    ) -> bool:
        """Conditional transition: only a task still in ``expected_state`` may move."""
        expected = (
            (expected_state,) if isinstance(expected_state, str) else tuple(expected_state)
        )
        fields = {**fields, "state": new_state, "updated_at": utcnow()}
        assignments = ", ".join(f"{name}=?" for name in fields)
        placeholders = ", ".join("?" for _ in expected)
        sql = f"UPDATE tasks SET {assignments} WHERE id=? AND state IN ({placeholders})"
        values = list(fields.values()) + [task_id, *expected]
        if expected_generation is not None:
            sql += " AND generation=?"
            values.append(expected_generation)
        with self.transaction() as conn:
            cur = conn.execute(sql, values)
            if cur.rowcount != 1:
                return False
            self._event(conn, task_id, new_state, fields.get("error"), fields["updated_at"])
            return True

    def event(self, task_id: str, event: str, detail: str | None = None) -> None:
        with self.transaction() as conn:
            self._event(conn, task_id, event, detail, utcnow())

    def events(self, task_id: str) -> list[sqlite3.Row]:
        return (
            self.connection()
            .execute("SELECT * FROM task_events WHERE task_id=? ORDER BY seq", (task_id,))
            .fetchall()
        )

    # -- arrivals --------------------------------------------------------
    def register_arrival(self, station: str, date: str, due_at: str) -> bool:
        """Insert or update a station-day watch; returns True if newly registered.

        Re-registering only changes the expected time.  The last confirmed
        package version and the most recently applied check are preserved, so an
        operator updating a due time never erases arrival evidence.
        """
        now = utcnow()
        with self.transaction() as conn:
            existing = conn.execute(
                "SELECT 1 FROM arrivals WHERE station=? AND date=?", (station, date)
            ).fetchone()
            conn.execute(
                "INSERT INTO arrivals (station, date, due_at, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(station, date) DO UPDATE SET "
                "due_at=excluded.due_at, updated_at=excluded.updated_at",
                (station, date, due_at, now, now),
            )
            return existing is None

    def arrival(self, station: str, date: str) -> sqlite3.Row | None:
        return (
            self.connection()
            .execute("SELECT * FROM arrivals WHERE station=? AND date=?", (station, date))
            .fetchone()
        )

    def list_arrivals(self) -> list[sqlite3.Row]:
        return (
            self.connection()
            .execute("SELECT * FROM arrivals ORDER BY due_at, station, date")
            .fetchall()
        )

    def begin_arrival_check(self, station: str, date: str) -> tuple[int, str]:
        """Allocate a monotonically increasing check sequence and start time.

        The sequence is persisted *before* the source is contacted, so two
        checks that overlap are totally ordered: only the highest sequence that
        has come back may be applied, and an older response arriving later is
        discarded.
        """
        started_at = utcnow()
        with self.transaction() as conn:
            cur = conn.execute(
                "UPDATE arrivals SET check_seq=check_seq+1, updated_at=? "
                "WHERE station=? AND date=?",
                (started_at, station, date),
            )
            if cur.rowcount != 1:
                raise KeyError(f"{station}/{date}")
            row = conn.execute(
                "SELECT check_seq FROM arrivals WHERE station=? AND date=?",
                (station, date),
            ).fetchone()
            return int(row["check_seq"]), started_at

    def apply_arrival_check(
        self,
        station: str,
        date: str,
        check_seq: int,
        started_at: str,
        observation: str,
        *,
        entry: dict[str, Any] | None = None,
        error: str | None = None,
    ) -> bool:
        """Record one directory observation if it is newer than the last applied one.

        ``observation`` is ``present``, ``not_found`` or ``unavailable``.  A
        ``not_found`` only means *withdrawn* when a version was confirmed
        earlier; otherwise it means *not arrived*.  ``unavailable`` never
        touches the confirmed version.

        A check that started before the local collection completed is stale by
        definition and is not allowed to overwrite the completed collection's
        state.
        """
        if observation not in {"present", "not_found", "unavailable"}:
            raise ValueError(f"unknown observation {observation!r}")
        now = utcnow()
        with self.transaction() as conn:
            row = conn.execute(
                "SELECT * FROM arrivals WHERE station=? AND date=?", (station, date)
            ).fetchone()
            if row is None or check_seq <= int(row["applied_seq"]):
                return False

            task = conn.execute(
                "SELECT state, completed_at, verified_sha256, verified_size "
                "FROM tasks WHERE station=? AND date=?",
                (station, date),
            ).fetchone()
            superseded = bool(
                task is not None
                and task["state"] == "completed"
                and task["completed_at"]
                and task["completed_at"] > started_at
            )

            fields: dict[str, Any] = {
                "applied_seq": check_seq,
                "last_checked_at": now,
                "updated_at": now,
            }
            if not superseded:
                if observation == "present":
                    entry = entry or {}
                    fields.update(
                        source_status="present",
                        last_error=None,
                        confirmed_sha256=entry.get("sha256"),
                        confirmed_size=entry.get("size"),
                        confirmed_etag=entry.get("etag"),
                        confirmed_revision=entry.get("revision"),
                        confirmed_url=entry.get("url"),
                        confirmed_at=now,
                    )
                elif observation == "not_found":
                    fields.update(
                        last_error=None,
                        source_status=(
                            "withdrawn" if row["confirmed_sha256"] else "not_arrived"
                        ),
                    )
                else:  # unavailable: cannot verify now, keep every confirmation
                    fields.update(source_status="unverifiable", last_error=error)

            assignments = ", ".join(f"{name}=?" for name in fields)
            conn.execute(
                f"UPDATE arrivals SET {assignments} WHERE station=? AND date=?",
                [*fields.values(), station, date],
            )
            return True

    def arrival_collected(
        self,
        station: str,
        date: str,
        *,
        sha256: str,
        size: int,
        etag: str,
        revision: str | None,
        url: str,
        completed_at: str,
    ) -> None:
        """A verified collection is fresher evidence than any earlier check.

        Only recorded when a watch exists; the arrival view derives readiness
        from the task row, so this mainly keeps the confirmed identity in sync
        when a refresh switches revisions.
        """
        now = utcnow()
        with self.transaction() as conn:
            conn.execute(
                "UPDATE arrivals SET source_status='present', last_error=NULL, "
                "confirmed_sha256=?, confirmed_size=?, confirmed_etag=?, "
                "confirmed_revision=?, confirmed_url=?, confirmed_at=?, updated_at=? "
                "WHERE station=? AND date=?",
                (sha256, size, etag, revision, url, completed_at, now, station, date),
            )

    @staticmethod
    def _event(conn: sqlite3.Connection, task_id: str, event: str, detail: str | None, at: str) -> None:
        conn.execute(
            "INSERT INTO task_events (task_id, at, event, detail) VALUES (?, ?, ?, ?)",
            (task_id, at, event, detail),
        )
