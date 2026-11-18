"""Station-day arrival monitoring: source vs. delivery status, ordering, restart."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from app.collector import Collector
from app.config import Settings
from app.main import create_app
from mock_source.app import app as source_app
from mock_source.app import state as source_state
from tests.conftest import free_port, run_server


class Stack:
    def __init__(self, source_url: str, api_url: str, settings: Settings, collector: Collector):
        self.source_url = source_url
        self.api_url = api_url
        self.settings = settings
        self.collector = collector


def _reset_source() -> None:
    source_state.revisions.clear()
    source_state.delay_seconds = 0.0
    source_state.chunk_delay_seconds = 0.0
    source_state.failing.clear()
    source_state.corrupting.clear()
    source_state.no_range.clear()
    source_state.missing.clear()
    source_state.failing_directory.clear()
    source_state.slow_directory.clear()
    source_state.requests.clear()


def _settings(tmp_path, source_port: int, **overrides) -> Settings:
    return Settings(
        source_base_url=f"http://127.0.0.1:{source_port}",
        data_dir=tmp_path / "data",
        http_timeout=15,
        chunk_size=8 * 1024,
        max_source_resyncs=3,
        arrival_check_timeout=overrides.pop("arrival_check_timeout", 15),
        **overrides,
    )


@pytest.fixture
async def arrival_stack(tmp_path):
    _reset_source()
    source_port = free_port()
    api_port = free_port()
    settings = _settings(tmp_path, source_port)
    collector = Collector(settings)
    api_app = create_app(settings, collector)
    async with run_server(source_app, source_port):
        async with run_server(api_app, api_port):
            async with httpx.AsyncClient(timeout=30) as client:
                yield Stack(
                    f"http://127.0.0.1:{source_port}",
                    f"http://127.0.0.1:{api_port}",
                    settings,
                    collector,
                ), client


async def register(client, api, station, date, due_at="08:00"):
    return await client.post(
        f"{api}/arrivals", json={"station": station, "date": date, "due_at": due_at}
    )


async def check(client, api, station, date):
    resp = await client.post(f"{api}/arrivals/{station}/{date}/check")
    assert resp.status_code == 200, resp.text
    return resp.json()


def _due_in(delta: timedelta) -> tuple[str, str]:
    """A date/due_at pair whose due instant is ``delta`` from now (UTC)."""
    instant = datetime.now(timezone.utc) + delta
    return instant.date().isoformat(), instant.strftime("%H:%M:%S")


async def test_register_returns_201_then_200_and_preserves_state(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    station, date = "REG", "2026-11-17"
    await client.post(
        f"{st.source_url}/admin/fault",
        json={"station": station, "date": date, "mode": "missing"},
    )
    first = await register(client, api, station, date)
    assert first.status_code == 201, first.text
    body = first.json()
    assert body["status"] == "unchecked"
    assert body["source_status"] == "unchecked"
    assert body["confirmed_sha256"] is None

    # A missing package reads as 404 -> not_arrived, source clearly consulted.
    checked = await check(client, api, "REG", "2026-11-17")
    assert checked["source_status"] == "not_arrived"
    assert checked["status"] == "not_arrived"

    again = await register(client, api, "REG", "2026-11-17", due_at="09:30")
    assert again.status_code == 200, again.text
    assert again.json()["due_at"] == "09:30:00"
    assert again.json()["status"] == "not_arrived"
    assert again.json()["last_checked_at"] == checked["last_checked_at"]

    listed = (await client.get(f"{api}/arrivals")).json()
    assert len(listed) == 1


async def test_not_arrived_then_confirmed_then_withdrawn(arrival_stack):
    st, client = arrival_stack
    source, api = st.source_url, st.api_url
    station, date = "WDR", "2026-11-17"
    await register(client, api, station, date)
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "missing"},
    )

    missing = await check(client, api, station, date)
    assert missing["status"] == "not_arrived"
    assert missing["confirmed_sha256"] is None

    # The package appears.
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "clear"},
    )
    present = await check(client, api, station, date)
    assert present["status"] == "pending_delivery"
    assert present["source_status"] == "present"
    assert present["confirmed_sha256"]
    confirmed = present["confirmed_sha256"]

    # The source pulls it back: a 404 after a confirmation is a withdrawal,
    # and the previously confirmed version must be retained.
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "missing"},
    )
    withdrawn = await check(client, api, station, date)
    assert withdrawn["status"] == "withdrawn"
    assert withdrawn["source_status"] == "withdrawn"
    assert withdrawn["confirmed_sha256"] == confirmed


async def test_timeout_and_5xx_are_unverifiable_but_keep_confirmed_version(arrival_stack):
    st, client = arrival_stack
    source, api = st.source_url, st.api_url
    station, date = "UNV", "2026-11-17"
    await register(client, api, station, date)
    present = await check(client, api, station, date)
    assert present["source_status"] == "present"
    confirmed = present["confirmed_sha256"]

    # 5xx on the directory.
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "directory_fail"},
    )
    unavailable = await check(client, api, station, date)
    assert unavailable["status"] == "unverifiable"
    assert unavailable["source_status"] == "unverifiable"
    assert unavailable["last_error"]
    assert unavailable["confirmed_sha256"] == confirmed

    # A gateway timeout is the same story: cannot verify, confirmation retained.
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "directory_slow"},
    )
    timed_out = await check(client, api, station, date)
    assert timed_out["status"] == "unverifiable"
    assert timed_out["confirmed_sha256"] == confirmed
    assert "504" in (timed_out["last_error"] or "")

    # And it recovers without losing the confirmed version.
    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "clear"},
    )
    recovered = await check(client, api, station, date)
    assert recovered["status"] == "pending_delivery"
    assert recovered["confirmed_sha256"] == confirmed


async def test_ready_only_after_verified_collection(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    station, date = "RDY", "2026-11-17"
    await register(client, api, station, date)

    present = await check(client, api, station, date)
    assert present["status"] == "pending_delivery"
    assert present["task_id"] is None
    assert present["collected"] is False

    # Create and start a collection: until it verifies, the watch stays pending.
    task = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()
    started = await client.post(f"{api}/tasks/{task['id']}/start")
    assert started.status_code == 200
    # Wait for completion.
    for _ in range(400):
        view = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "completed", view
    view_id = view["id"]

    ready = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert ready["status"] == "ready", ready
    assert ready["collected"] is True
    assert ready["task_id"] == view_id
    assert ready["confirmed_sha256"] == ready["confirmed_sha256"]
    assert ready["digest_matches"] is True


async def test_digest_mismatch_keeps_pending_delivery(arrival_stack):
    st, client = arrival_stack
    source, api = st.source_url, st.api_url
    station, date = "MIS", "2026-11-17"
    await register(client, api, station, date)
    await check(client, api, station, date)

    task = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()
    await client.post(f"{api}/tasks/{task['id']}/start")
    for _ in range(400):
        view = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "completed"
    assert (await client.get(f"{api}/arrivals/{station}/{date}")).json()["status"] == "ready"

    # Source swaps revision: the directory now advertises a digest the local
    # package does not have, so the watch is owed again rather than ready.
    await client.post(
        f"{source}/admin/revision", json={"station": station, "date": date, "revision": "v2"}
    )
    swapped = await check(client, api, station, date)
    assert swapped["digest_matches"] is False
    assert swapped["status"] == "pending_delivery"
    assert swapped["collected"] is True

    # Refresh the collection: readiness follows the new verified version.
    await client.post(f"{api}/tasks/{task['id']}/refresh")
    for _ in range(400):
        view2 = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view2["state"] == "completed" and view2["verified_sha256"] != view["verified_sha256"]:
            break
        await asyncio.sleep(0.05)
    final = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert final["status"] == "ready", final
    assert final["confirmed_sha256"] == view2["verified_sha256"]


async def test_overdue_after_due_time_and_clears_when_ready(arrival_stack):
    st, client = arrival_stack
    api, source = st.api_url, st.source_url
    past_date, past_time = _due_in(timedelta(minutes=-5))
    await client.post(
        f"{source}/admin/fault",
        json={"station": "OVD", "date": past_date, "mode": "missing"},
    )
    await register(client, api, "OVD", past_date, past_time)
    view = await check(client, api, "OVD", past_date)
    assert view["status"] == "not_arrived"
    assert view["overdue"] is True

    # Clearing the arrival clears the overdue flag.
    await client.post(
        f"{source}/admin/fault",
        json={"station": "OVD", "date": past_date, "mode": "clear"},
    )
    overdue_pending = await check(client, api, "OVD", past_date)
    assert overdue_pending["status"] == "pending_delivery"
    assert overdue_pending["overdue"] is True

    task = (
        await client.post(f"{api}/tasks", json={"station": "OVD", "date": past_date})
    ).json()
    await client.post(f"{api}/tasks/{task['id']}/start")
    for _ in range(400):
        done = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if done["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert done["state"] == "completed", done
    ready = (await client.get(f"{api}/arrivals/OVD/{past_date}")).json()
    assert ready["status"] == "ready"
    assert ready["overdue"] is False

    # Not-yet-due but already present is not overdue.
    future_date, future_time = _due_in(timedelta(hours=3))
    future_station = "OVDF"
    await register(client, api, future_station, future_date, future_time)
    pending = await check(client, api, future_station, future_date)
    assert pending["status"] == "pending_delivery"
    assert pending["overdue"] is False

    # Scan /arrivals carries status and overdue per watch.
    await client.post(
        f"{source}/admin/fault",
        json={"station": "OVDMISS", "date": past_date, "mode": "missing"},
    )
    await register(client, api, "OVDMISS", past_date, past_time)
    listed = (await client.get(f"{api}/arrivals")).json()
    by_key = {(v["station"], v["date"]): v for v in listed}
    assert by_key[("OVD", past_date)]["status"] == "ready"
    assert by_key[("OVD", past_date)]["overdue"] is False
    assert by_key[("OVDMISS", past_date)]["overdue"] is True
    assert by_key[(future_station, future_date)]["overdue"] is False


async def test_older_check_cannot_overwrite_newer_check(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    station, date = "ORD", "2026-11-17"
    await register(client, api, station, date)
    store = st.collector.store

    # Two overlapping checks: the earlier-started one returns 404 (not arrived),
    # the later-started one sees the package.  The later result must stick even
    # when the older response is applied afterwards.
    older_seq, older_started = store.begin_arrival_check(station, date)
    newer_seq, newer_started = store.begin_arrival_check(station, date)
    assert newer_seq > older_seq
    newer = await check(client, api, station, date)
    assert newer["source_status"] == "present"

    store.apply_arrival_check(station, date, older_seq, older_started, "not_found")
    final = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert final["source_status"] == "present"
    assert final["status"] == "pending_delivery"
    assert final["last_checked_at"] == newer["last_checked_at"]


async def test_stale_check_cannot_overwrite_completed_collection(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    station, date = "STALE", "2026-11-17"
    await register(client, api, station, date)
    store = st.collector.store

    # A check starts *before* the collection completes and comes back after it.
    seq, started = store.begin_arrival_check(station, date)
    task = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()
    await client.post(f"{api}/tasks/{task['id']}/start")
    for _ in range(400):
        view = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "completed"
    ready = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert ready["status"] == "ready"

    # The late, pre-completion 404 is discarded: it carries no evidence that the
    # verified collection is invalid.
    store.apply_arrival_check(station, date, seq, started, "not_found")
    after = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert after["status"] == "ready"
    assert after["source_status"] == "present"
    assert after["digest_matches"] is True


async def test_restart_preserves_due_time_confirmed_version_and_status(tmp_path):
    _reset_source()
    source_port = free_port()
    api_port = free_port()
    settings = _settings(tmp_path, source_port)
    collector = Collector(settings)
    api_app = create_app(settings, collector)
    station, date = "RST", "2026-11-17"
    async with run_server(source_app, source_port):
        async with run_server(api_app, api_port):
            api = f"http://127.0.0.1:{api_port}"
            async with httpx.AsyncClient(timeout=30) as client:
                await register(client, api, station, date, "06:15")
                present = await check(client, api, station, date)
                assert present["source_status"] == "present"
                confirmed = present["confirmed_sha256"]

    # Restart: new Collector/app on the same data dir.
    fresh = Collector(settings)
    fresh_app = create_app(settings, fresh)
    async with run_server(source_app, source_port):
        async with run_server(fresh_app, api_port):
            api = f"http://127.0.0.1:{api_port}"
            async with httpx.AsyncClient(timeout=30) as client:
                reloaded = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
                assert reloaded["due_at"] == "06:15:00"
                assert reloaded["source_status"] == "present"
                assert reloaded["confirmed_sha256"] == confirmed
                assert reloaded["status"] == "pending_delivery"

                # A 404 after the restart still means withdrawn, not not-arrived.
                await client.post(
                    f"http://127.0.0.1:{source_port}/admin/fault",
                    json={"station": station, "date": date, "mode": "missing"},
                )
                withdrawn = await check(client, api, station, date)
                assert withdrawn["status"] == "withdrawn"
                assert withdrawn["confirmed_sha256"] == confirmed
                assert withdrawn["due_at"] == "06:15:00"


async def test_watch_registered_after_collection_is_immediately_ready(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    station, date = "LATER", "2026-11-17"
    task = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()
    await client.post(f"{api}/tasks/{task['id']}/start")
    for _ in range(400):
        view = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "completed"

    registered = (await register(client, api, station, date)).json()
    assert registered["status"] == "ready"
    assert registered["collected"] is True
    assert registered["digest_matches"] is True
    assert registered["source_status"] == "unchecked"


async def test_transient_check_failure_after_ready_reports_unverifiable(arrival_stack):
    """A source hiccup is reported, but overdue must not fire on done work."""
    st, client = arrival_stack
    source, api = st.source_url, st.api_url
    station, date = "RDYU", "2026-11-17"
    await register(client, api, station, date)
    task = (await client.post(f"{api}/tasks", json={"station": station, "date": date})).json()
    await client.post(f"{api}/tasks/{task['id']}/start")
    for _ in range(400):
        view = (await client.get(f"{api}/tasks/{task['id']}")).json()
        if view["state"] in {"completed", "failed"}:
            break
        await asyncio.sleep(0.05)
    assert view["state"] == "completed"
    ready = (await client.get(f"{api}/arrivals/{station}/{date}")).json()
    assert ready["status"] == "ready"

    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "directory_fail"},
    )
    degraded = await check(client, api, station, date)
    # Operator sees the source problem...
    assert degraded["status"] == "unverifiable"
    assert degraded["source_status"] == "unverifiable"
    # ...but the delivered, matching package is still described and not overdue.
    assert degraded["collected"] is True
    assert degraded["digest_matches"] is True
    assert degraded["overdue"] is False
    assert degraded["confirmed_sha256"] == ready["confirmed_sha256"]

    await client.post(
        f"{source}/admin/fault",
        json={"station": station, "date": date, "mode": "clear"},
    )
    recovered = await check(client, api, station, date)
    assert recovered["status"] == "ready"


async def test_client_side_timeout_marks_unverifiable(tmp_path):
    """A real client timeout (slow directory), not just a 5xx, is unverifiable."""
    _reset_source()
    source_port = free_port()
    api_port = free_port()
    settings = _settings(tmp_path, source_port, arrival_check_timeout=0.15)
    collector = Collector(settings)
    api_app = create_app(settings, collector)
    station, date = "SLOWT", "2026-11-17"
    async with run_server(source_app, source_port):
        async with run_server(api_app, api_port):
            api = f"http://127.0.0.1:{api_port}"
            source = f"http://127.0.0.1:{source_port}"
            async with httpx.AsyncClient(timeout=30) as client:
                await register(client, api, station, date)
                confirmed_view = await check(client, api, station, date)
                assert confirmed_view["source_status"] == "present"
                confirmed = confirmed_view["confirmed_sha256"]

                await client.post(f"{source}/admin/delay", json={"seconds": 1.0})
                timed_out = await check(client, api, station, date)
                assert timed_out["status"] == "unverifiable"
                assert "timed out" in (timed_out["last_error"] or "")
                assert timed_out["confirmed_sha256"] == confirmed

                await client.post(f"{source}/admin/delay", json={"seconds": 0})
                recovered = await check(client, api, station, date)
                assert recovered["status"] == "pending_delivery"
                assert recovered["confirmed_sha256"] == confirmed


async def test_arrival_input_validation(arrival_stack):
    st, client = arrival_stack
    api = st.api_url
    assert (await client.post(f"{api}/arrivals", json={"station": "S", "date": "2026-11-17", "due_at": "8am"})).status_code == 422
    assert (await client.post(f"{api}/arrivals", json={"station": "S", "date": "2026-13-40", "due_at": "08:00"})).status_code == 422
    assert (await client.post(f"{api}/arrivals", json={"station": "../x", "date": "2026-11-17", "due_at": "08:00"})).status_code == 422
    assert (await client.get(f"{api}/arrivals/NOPE/2026-11-17")).status_code == 404
    assert (await client.post(f"{api}/arrivals/NOPE/2026-11-17/check")).status_code == 404
