# Observation Archive Collector

A small FastAPI service that collects per-station/per-day observation archives
from a directory-driven source, with pause/resume, restart-safe progress and
verify-before-download semantics.

## Components

| Service | Port | Purpose |
| --- | --- | --- |
| `collector` | 8000 | Collection API + OpenAPI docs at `/docs` |
| `source` | 9000 | Local mock observation source with strong ETags, Range, revisions, latency and fault injection |

## Run with Docker Compose

```bash
docker compose up --build
```

- API docs / demo entry point: <http://localhost:8000/docs>
- Root descriptor: <http://localhost:8000/> lists all endpoints
- Source admin state: <http://localhost:9000/admin/state>

Docker is not required for the tests; they start both ASGI apps on loopback
ports in-process.

A scripted end-to-end demonstration (collect → pause → resume → revision switch
→ verified download):

```bash
python scripts/demo.py
```

Local (non-Docker) run:

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn mock_source.app:app --port 9000 &
SOURCE_BASE_URL=http://127.0.0.1:9000 COLLECTOR_DATA_DIR=./data \
  uvicorn app.main:app --port 8000
python scripts/demo.py
```

`POST /tasks` returns HTTP 201 for new tasks; an existing station+date returns
the current task.

## Station-day arrival monitoring

An operator registers a station, an observation date and the wall-clock time by
which that date's package is owed.  The watch answers the question that decides
whether to chase the station or retry the collection: *is the package actually
there yet, and if not, why?*

```bash
# register (201 new watch, 200 only the due time changed)
curl -X POST localhost:8000/arrivals \
  -H 'content-type: application/json' \
  -d '{"station":"54511","date":"2026-11-17","due_at":"08:00"}'

# re-read the source directory on demand and return the refreshed status
curl -X POST localhost:8000/arrivals/54511/2026-11-17/check
curl -X POST localhost:8000/arrivals/check          # all watches
curl localhost:8000/arrivals                        # list, flags overdue
```

| `status` | Meaning | `source_status` | Action |
| --- | --- | --- | --- |
| `unchecked` | Registered but the source has not been consulted yet | `unchecked` | Run a check |
| `not_arrived` | The directory was read and has no package, and none was ever confirmed | `not_arrived` | Chase the station |
| `withdrawn` | A package was confirmed earlier, the directory now 404s | `withdrawn` | Re-chase; the confirmed version is retained |
| `unverifiable` | Timeout, 5xx, network error or malformed directory | `unverifiable` (+ `last_error`) | Retry the check; the confirmed version is retained |
| `pending_delivery` | Directory has a package, but collection is incomplete or the digest does not match | `present` | Collect / refresh |
| `ready` | Collected **and** verified, and the digest still matches the directory | `present` | Nothing |

A source-availability problem (`withdrawn`, `unverifiable`) is reported as the
status even when an earlier collection was ready, because it describes what the
source says *now*; the `collected` and `digest_matches` fields still describe the
local delivery, and the next successful check returns the watch to `ready`.

`overdue` is true whenever the due time has passed and the watch is not
delivered, i.e. collection has not completed with a matching digest.  It is
computed at read time, so it updates as time passes and as collections finish;
a delivered, digest-matching watch is never overdue, even while the source is
temporarily unreachable.

Time zone and check timeout are configurable:

| Variable | Default | Meaning |
| --- | --- | --- |
| `COLLECTOR_TIMEZONE` | `UTC` | Zone in which `due_at` wall-clock times are interpreted, i.e. when `overdue` starts |
| `ARRIVAL_CHECK_TIMEOUT` | `SOURCE_HTTP_TIMEOUT` | Per-check directory timeout; exceeding it yields `unverifiable` |

The service never checks on a schedule and never contacts the source at
registration or startup; checks happen when an operator asks, and once after
each collection verifies (so a refresh that switches revision keeps the watch in
sync).  A watch keeps `confirmed_sha256` / `confirmed_size` / `confirmed_etag` /
`confirmed_revision` / `confirmed_at` for the last version the source confirmed,
across timeouts and 404s.

Ordering guarantees:

- Every check reserves a persistent sequence number before it contacts the
  source.  Results are applied only if their sequence is newer than the last
  applied one, so a slow, older check cannot overwrite a newer one.
- A check that started before the local collection completed is discarded: a
  stale 404 can never undo a verified collection.
- Restarting the service preserves the due time, the confirmed version and the
  source status (all in SQLite).

## API

| Method & path | Meaning |
| --- | --- |
| `POST /tasks` `{station,date}` | Create (or return the existing) task; one task per station+date |
| `POST /tasks/{id}/start` | Start a queued/paused/failed task |
| `POST /tasks/{id}/pause` | Pause; returns only after in-flight writes can no longer land |
| `POST /tasks/{id}/resume` | Resume from durable progress |
| `POST /tasks/{id}/refresh` | Re-read the directory for a completed task and re-collect if it moved |
| `GET /tasks`, `GET /tasks/{id}` | List / inspect tasks (state, bytes, percent, expected vs verified size & SHA-256, error) |
| `GET /tasks/{id}/events` | Append-only event log for the task |
| `GET /tasks/{id}/package` | Download the archive; `409` unless completed and verified |
| `POST /arrivals` `{station,date,due_at}` | Register (201) or update the due time of (200) a station-day watch |
| `GET /arrivals` | List watches with status and `overdue` |
| `GET /arrivals/{station}/{date}` | Inspect one watch |
| `POST /arrivals/{station}/{date}/check` | Re-read the directory for one watch |
| `POST /arrivals/check` | Re-read the directory for every watch |

`GET /tasks` accepts `?state=running|paused|completed|failed|queued`.

## Correctness guarantees

1. **Directory is authoritative.** Each attempt reads size and SHA-256 from the
   source directory; nothing is trusted from an earlier attempt unless the whole
   identity (URL + strong ETag + size + digest) still matches.
2. **Resume only within one version.** The part file name embeds a hash of the
   source identity. If the directory reports a changed revision, partial bytes
   and metadata are discarded before a fresh transfer starts, so bytes from two
   versions are never concatenated.
3. **Range + If-Range.** Resumes send `Range: bytes=N-` and `If-Range: <strong
   ETag>`. A mismatched ETag, a wrong `Content-Range`, or a 412/416 causes a
   re-read instead of an append. A server that ignores Range but returns the
   same ETag is handled by truncating and restarting that version from zero
   (never appending a full body to partial data).
4. **Pause is a generation fence.** Pause bumps `generation` transactionally
   before responding; every worker write is a compare-and-set on
   `(state='running', generation)`. Late chunks/responses therefore cannot
   advance progress, mark completion, or publish a package after the pause
   response.
5. **Restart-safe.** Running tasks are flipped to `paused` at startup; the part
   file and byte count survive. With `AUTO_RESUME=true` only tasks interrupted by
   the restart (and queued tasks) resume automatically — explicit user pauses are
   left alone.
6. **Verify before exposure.** Completion requires the downloaded file's length
   and SHA-256 to equal the directory entry's. The file is written to a temp
   name and atomically renamed; the task becomes `completed` only after the
   rename. Until then — and for failed tasks — `GET .../package` returns 409.
   The directory is re-read once more just before publishing so a mid-transfer
   revision swap is discarded, not published.
7. **Failure keeps the reason.** Failed tasks retain `error`; transient failures
   (timeouts, 5xx, network) keep their partial prefix and can be retried via
   `start`; terminal failures (bad metadata, repeated verification/source
   mismatch) delete partial data.

## Source mock controls

```bash
# switch the revision served for a station/date (changes body, size, digest)
curl -X POST localhost:9000/admin/revision \
  -H 'content-type: application/json' \
  -d '{"station":"54511","date":"2026-11-17","revision":"v2"}'

# add 300 ms header delay and 10 ms per-chunk delay
curl -X POST localhost:9000/admin/delay \
  -H 'content-type: application/json' -d '{"seconds":0.3,"chunk_seconds":0.01}'

# simulate outage (503) or a corrupted body (honest digest, tampered bytes)
curl -X POST localhost:9000/admin/fault \
  -H 'content-type: application/json' -d '{"station":"54511","date":"2026-11-17","mode":"fail"}'
```

`mode` accepts:

| mode | Effect |
| --- | --- |
| `fail` | Package request answers 503 (outage) |
| `corrupt` | Package serves a tampered body with an honest digest |
| `no_range` | Package ignores `Range` |
| `missing` | Directory and package answer 404 — the package is absent / withdrawn |
| `directory_fail` | Directory answers 503 — cannot verify |
| `directory_slow` | Directory answers 504 — cannot verify (gateway timeout) |
| `clear` | Back to normal |

`GET /admin/state` also shows the recent package and directory requests,
including their `Range`/`If-Range` headers.

## Tests

```bash
pytest -q
```

The suite runs the real API and the real mock source on loopback ports and
covers: full verified flow, duplicate task creation, pause with a late response
(progress/completion must not move), restart recovery with a real `Range`
resume, revision change mid-pause (old bytes discarded), corruption → failure
with no downloadable package, outage → failure with reason → successful retry, refresh replacing a package on
revision change, a source that ignores Range (clean restart, no append), a pause
issued before a delayed response arrives, and input validation.

`tests/test_arrivals.py` covers arrival monitoring: registration (201/200 and
state preserved), 404 → not-arrived before the first confirmation and →
withdrawn after it, 5xx and timeouts → unverifiable without erasing the
confirmed version, ready only after a verified collection, digest mismatch →
pending delivery, overdue after the due time (and cleared by `ready`), an older
check losing to a newer one, a pre-completion check losing to the completed
collection, restart persistence, and input validation.
