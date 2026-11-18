"""Station-day arrival monitoring.

A watch says: station S owes the package for date D by wall-clock time T.
An operator asks "has it arrived, and if not, why?" and must get an answer that
distinguishes the situations that call for different actions:

===========================  ==================  =====================
situation                    status              action
===========================  ==================  =====================
no package yet               ``not_arrived``     chase the station
package gone after arrival   ``withdrawn``       re-chase / restore
cannot check                 ``unverifiable``    retry the check
present but not collected    ``pending_delivery``  collect / retry
collected but digest differs ``pending_delivery``  refresh / re-collect
collected and digest matches ``ready``           nothing
===========================  ==================  =====================

Ordering rules
---------------
* Every check reserves a persistent sequence number *before* it touches the
  source.  Only the highest sequence that has returned is applied, so a slow old
  check can never overwrite a newer one.
* A check that started before the local collection completed cannot overwrite
  the completed result.
* Only the *most recently applied* check describes the source status now.  A
  timeout or 5xx therefore reports ``unverifiable`` rather than resurrecting an
  earlier one — but it never deletes the confirmed version, which remains in
  ``confirmed_*`` for as long as the source says nothing new.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime

from .directory import (
    DirectoryMalformed,
    DirectoryNotFound,
    DirectoryUnavailable,
    absolute_url,
    read_directory,
)
from .models import (
    ArrivalStatus,
    ArrivalView,
    SourceStatus,
    TaskState,
    due_instant,
)
from .store import Store

log = logging.getLogger("collector.arrivals")


class ArrivalMonitor:
    def __init__(
        self,
        store: Store,
        timezone,
        client_provider,
        source_base_url: str,
        check_timeout: float,
    ):
        self.store = store
        self.tz = timezone
        self._client_provider = client_provider
        self.source_base_url = source_base_url
        self.check_timeout = check_timeout
        self._locks: dict[tuple[str, str], asyncio.Lock] = {}

    # -- registration ----------------------------------------------------
    def register(self, station: str, date: str, due_at: str) -> tuple[ArrivalView, bool]:
        created = self.store.register_arrival(station, date, due_at)
        return self.view(station, date), created

    def views(self) -> list[ArrivalView]:
        return [self._compose(row) for row in self.store.list_arrivals()]

    def view(self, station: str, date: str) -> ArrivalView:
        row = self.store.arrival(station, date)
        if row is None:
            raise KeyError(f"{station}/{date}")
        return self._compose(row)

    # -- checks ----------------------------------------------------------
    async def check(self, station: str, date: str) -> tuple[ArrivalView, int]:
        """Re-read the directory for one watch and return its fresh view.

        Checks for the same station/day are serialised.  The persistent sequence
        additionally protects across processes and across a restart.
        """
        key = (station, date)
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            check_seq, started_at = self.store.begin_arrival_check(station, date)
            await self._observe(station, date, check_seq, started_at)
            return self.view(station, date), check_seq

    async def refresh_after_collection(self, station: str, date: str) -> None:
        """Follow a completed (or revision-switched) collection with a fresh check.

        The check starts *after* the collection completed, so it is allowed to
        update the confirmed identity.  Failures leave the just-verified
        collection untouched.
        """
        if self.store.arrival(station, date) is None:
            return
        try:
            await self.check(station, date)
        except Exception:  # noqa: BLE001 - readiness must not depend on the check
            log.warning("post-collection arrival check failed for %s/%s", station, date, exc_info=True)

    async def check_all(self) -> None:
        for row in self.store.list_arrivals():
            try:
                await self.check(row["station"], row["date"])
            except Exception:  # noqa: BLE001 - one bad watch must not stop the rest
                log.warning(
                    "arrival check failed for %s/%s", row["station"], row["date"], exc_info=True
                )

    async def _observe(self, station: str, date: str, check_seq: int, started_at: str):
        try:
            entry = await read_directory(
                self._client_provider(),
                self.source_base_url,
                station,
                date,
                timeout=self.check_timeout,
            )
        except DirectoryNotFound:
            self.store.apply_arrival_check(
                station, date, check_seq, started_at, "not_found"
            )
            return None
        except (DirectoryUnavailable, DirectoryMalformed) as exc:
            # Timeout, 5xx, network or an untrustworthy payload: we cannot say
            # anything about arrival right now.  Keep the confirmed version.
            self.store.apply_arrival_check(
                station, date, check_seq, started_at, "unavailable", error=str(exc)
            )
            return None
        else:
            self.store.apply_arrival_check(
                station,
                date,
                check_seq,
                started_at,
                "present",
                entry={
                    "sha256": entry.sha256,
                    "size": entry.size,
                    "etag": entry.etag,
                    "revision": entry.revision,
                    "url": absolute_url(self.source_base_url, entry.url),
                },
            )
            return entry

    # -- composition -----------------------------------------------------
    def _compose(self, row) -> ArrivalView:
        task = self.store.find(row["station"], row["date"])
        collected = _collection_ready(task)
        # A verified collection already proves size and digest against the
        # directory as it was at collection time, so it is ready even before the
        # first check of a watch registered afterwards.  Once a check has
        # confirmed a *specific* version, readiness additionally requires the
        # published package to still match it (a later revision switch is owed).
        digest_matches = bool(
            collected
            and (
                row["confirmed_sha256"] is None
                or (
                    task["verified_sha256"] == row["confirmed_sha256"]
                    and task["verified_size"] == row["confirmed_size"]
                )
            )
        )

        source_status = SourceStatus(row["source_status"])
        # Source-state problems are reported even when an earlier collection is
        # ready: they describe what the source says *now*, which is exactly what
        # decides whether to chase it.  ``collected``/``digest_matches`` still
        # expose the local delivery facts, and the next successful check returns
        # the watch to ``ready``.  A freshly verified collection re-checks the
        # directory, so this window is normally short.
        if source_status == SourceStatus.WITHDRAWN:
            status = ArrivalStatus.WITHDRAWN
        elif source_status == SourceStatus.UNVERIFIABLE:
            status = ArrivalStatus.UNVERIFIABLE
        elif collected:
            status = ArrivalStatus.READY if digest_matches else ArrivalStatus.PENDING_DELIVERY
        elif source_status == SourceStatus.PRESENT:
            # Directory has a package, but local collection is not complete or
            # its digest no longer matches: still owed.
            status = ArrivalStatus.PENDING_DELIVERY
        elif source_status == SourceStatus.NOT_ARRIVED:
            status = ArrivalStatus.NOT_ARRIVED
        else:
            # Never checked: nothing is known about the source yet.
            status = ArrivalStatus.UNCHECKED

        # Overdue tracks delivery, not source availability: once the date's
        # package is collected and its digest still matches, a transient source
        # hiccup must not resurrect an overdue alarm for work already done.
        delivery_ready = collected and digest_matches

        return ArrivalView(
            station=row["station"],
            date=row["date"],
            due_at=row["due_at"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            status=status,
            overdue=self._overdue(row["date"], row["due_at"], delivery_ready),
            source_status=source_status,
            last_checked_at=row["last_checked_at"],
            last_error=row["last_error"],
            confirmed_sha256=row["confirmed_sha256"],
            confirmed_size=row["confirmed_size"],
            confirmed_etag=row["confirmed_etag"],
            confirmed_revision=row["confirmed_revision"],
            confirmed_url=row["confirmed_url"],
            confirmed_at=row["confirmed_at"],
            task_id=task["id"] if task is not None else None,
            task_state=TaskState(task["state"]) if task is not None else None,
            collected=collected,
            digest_matches=digest_matches,
        )

    def _overdue(self, date: str, due_at: str, delivery_ready: bool) -> bool:
        if delivery_ready:
            return False
        now = datetime.now(self.tz)
        return now > due_instant(date, due_at, self.tz)


def _collection_ready(task) -> bool:
    """Completed *and* verified: only that counts as the package being delivered."""
    return bool(
        task is not None
        and task["state"] == "completed"
        and task["verified_sha256"]
        and task["verified_size"] is not None
        and task["verified_size"] == task["expected_size"]
        and task["verified_sha256"] == task["expected_sha256"]
    )
