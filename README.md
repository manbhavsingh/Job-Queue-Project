# PostgreSQL Job Queue: Leases, Retries and Idempotency

A small distributed job queue demonstrating recoverable worker leases, concurrent job claiming, idempotent submission, effect-claim deduplication, and a FastAPI interface. The implementation is a learning prototype, not a production guarantee of exactly-once external effects.

## Architecture

```text
producer.py  →  [ jobs table (Postgres) ]  ←→  worker.py (N instances)
                        ↑                            ↓
                    reaper.py                   effects.py
                 (recovers stuck jobs)      (effect-claim tracking)

api.py  →  HTTP layer over the same tables (submit / status / requeue)
```

PostgreSQL coordinates workers through row locks. There is no separate message broker. Expired leases permit redelivery until the retry limit is reached.

| Concern | Mechanism | Evidence |
|---|---|---|
| Duplicate submission | Unique `idempotency_key`, insert on conflict | [producer.py](producer.py), [schema.sql](schema.sql) |
| Concurrent claiming | `SELECT ... FOR UPDATE SKIP LOCKED` and transactional state update | [worker.py](worker.py) |
| Recover abandoned work | Expiring lease and background reaper | [reaper.py](reaper.py) |
| Effect deduplication | Primary-key claim record in `job_effects` | [effects.py](effects.py) |
| Retry exhaustion | Attempt limit and `dead_letter` | [worker.py](worker.py), [reaper.py](reaper.py) |

## Quickstart (local disposable test database)

Prerequisites: Python 3, Docker (or an equivalent local PostgreSQL instance), and an unused localhost port 5432. Run from the repository root in a shell. The demo uses local-only development credentials; do not use them in production.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install psycopg2-binary fastapi uvicorn

docker run --rm -d --name jobqueue-demo \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=jobqueue \
  -p 127.0.0.1:5432:5432 postgres:16
# Wait until the following reports that the database is accepting connections:
docker exec jobqueue-demo pg_isready -U postgres -d jobqueue
docker exec -i jobqueue-demo psql -U postgres -d jobqueue < schema.sql

# The normal scripts use libpq's environment defaults for user/password,
# whereas chaos_test.py currently hardcodes these local demo credentials.
export PGUSER=postgres PGPASSWORD=postgres
```

**Crash-recovery demonstration:** run this first, in a fresh database, with no other workers/reapers running. The demo removes the local `outbox.log` and uses a fixed idempotency key, so use a disposable checkout and reset the demo database before repeating.

```bash
python chaos_test.py
```

The script submits a job, intentionally terminates a worker after its simulated effect but before completion, expires the lease, runs a recovery cycle, and checks that the local effect log contains exactly one matching line. This tests one specific crash window; it does not prove arbitrary-crash or real external exactly-once delivery. The script is linked for inspection: [chaos_test.py](chaos_test.py).

For API exploration, start the server in another terminal with the same virtual environment and PostgreSQL environment:

```bash
uvicorn api:app --port 8000
```

Open `http://127.0.0.1:8000/docs` for interactive API documentation. For manual queue processing, use the following commands from the same environment (not simultaneously with the crash demo):

```bash
python producer.py
python worker.py       # exits when no pending jobs remain
python reaper.py       # runs continuously; Ctrl+C to stop
```

Stop the disposable database container when done: `docker stop jobqueue-demo`. The commands above are derived from the source; this documentation change did not execute the Docker/PostgreSQL demo.

## Current reliability boundaries

This repository does **not** claim general exactly-once external effects.

- The existing crash test covers **after effect / before acknowledgement** only.
- `try_claim_effect()` commits an effect marker before the worker writes the local log. A crash after the marker commits but before the append can leave zero actual effects. A retry then skips the effect and marks the job complete. The marker tracks a claim, not proof of durable delivery.
- Completion and failure updates currently match by job ID alone; there is no compare-and-set against the current lease owner or fencing token. A delayed worker may update a job after lease expiry and reassignment.
- `claim_job()` returns the original attempt count before incrementing it. The immediate failure path therefore uses a stale count when deciding whether to dead-letter.
- The API and CLI are prototypes. Dependencies are not lockfile-pinned and the demonstration does not cover real email/payment providers, long-running work or production security.

A concrete next iteration is to make the simulated effect and acknowledgment transactional in PostgreSQL, use ownership/fencing checks for state transitions, use a persistent outbox with downstream idempotency for external effects, and add deterministic tests for each crash window and stale lease. The guarantee must then match the failure model that the tests actually cover.

## Design trade-offs

PostgreSQL is a useful baseline: ACID transactions and `SKIP LOCKED` enable simple atomic claiming. A dedicated broker may be preferable at larger throughput or if push-based delivery and partitioned scaling are needed. A lease lets the system recover abandoned work without relying on the failed worker to report its own crash, but it must be paired with ownership protection to avoid stale updates.

The prototype is intentionally narrow; it does not provide strict global job ordering or horizontal scaling beyond a single database primary.
