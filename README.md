# Fault-Tolerant PostgreSQL Job Queue (V2)

A Python/FastAPI distributed queue using PostgreSQL instead of a separate broker. Multiple workers claim work concurrently, expired leases recover automatically, failed jobs retry with bounded backoff, and a transactional outbox separates job completion from effect delivery.

**Verification:** [GitHub Actions: 16 passing integration tests and three-worker Docker Compose smoke test](https://github.com/manbhavsingh/Job-Queue-Project/actions/runs/53082402944).

## Architecture

```mermaid
flowchart LR
    Client --> API[FastAPI / producer]
    API --> J[(jobs)]
    J --> W[Workers: SKIP LOCKED]
    W -->|same transaction| J
    W -->|same transaction| O[(job_outbox)]
    R[Lease reaper] --> J
    O --> D[Dispatcher]
    D -->|stable event ID| S[(Demo receiver)]
    D -->|ack after receipt| O
```

| Mechanism | Implementation |
|---|---|
| Submission deduplication | Unique idempotency key; conflicting payload/key reuse rejected |
| Concurrent workers | Atomic `FOR UPDATE SKIP LOCKED` claim and updated attempt count |
| Lease fencing | Fresh UUID per claim, compare-and-set completion/failure, expiry check and renewal |
| Crash recovery | Reaper returns expired work to pending or dead-letters exhausted work |
| Retries | Exponential backoff capped at 60s; configurable attempt limit |
| Durable intent | Outbox insert and job completion share one PostgreSQL transaction |
| Delivery | Retryable dispatcher with stable event ID and idempotent simulated receiver |

**Guarantee:** the queue supports deduplicated submission and at-least-once job *attempts* until retry exhaustion. Once a job commits completion, its delivery intent is durable. The demo receiver deduplicates each event ID transactionally, including when the dispatcher crashes after receipt but before its acknowledgement. This is not exactly-once delivery to arbitrary external services. No real email or payments are sent.

## Start locally

Requires Docker Compose. This uses loopback-only bindings and development credentials. Do not expose the unauthenticated API or database publicly.

```bash
docker compose up --build --scale worker=3 -d
docker compose ps
```

Open **http://localhost:8000** for the operations dashboard (live counters, submit, recent jobs, status filters and dead-letter requeue). Visit **http://localhost:8000/docs** for interactive Swagger API documentation. Submit a simulated email:

```bash
curl -s -X POST http://localhost:8000/jobs \
  -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"demo-1","job_type":"send_email","payload":{"to":"demo@example.invalid"},"max_attempts":3}'
curl -s http://localhost:8000/queue/stats
curl -s http://localhost:8000/queue/delivery-stats
# Replace 1 with returned job_id:
curl -s http://localhost:8000/jobs/1
docker compose logs -f worker dispatcher reaper
```

Reusing the exact request returns the existing ID; reusing the key for a different request returns HTTP 409. `completed` means processing and outbox insertion are committed; `delivery_status` distinguishes `not_queued`, `pending`, and `delivered`. Submit `echo` for arbitrary JSON object demo payloads; unsupported jobs or invalid email payloads fail and eventually dead-letter. No external provider is contacted.

```bash
docker compose down
```

The V2 volume persists by default. A separate V2 database/schema is required; **do not use an existing V1 database**. V1 markers indicate only attempted claims, not verified deliveries. Back up old data and reconcile independently if migrating; there is intentionally no automatic destructive migration.

## API

| Method | Route | Result |
|---|---|---|
| POST | /jobs | Submit or reuse matching request |
| GET | /jobs | Recent jobs with optional status filter and limit |
| GET | /jobs/{id} | Job attempt count, status and delivery status |
| GET | /queue/stats | Counts by job state |
| GET | /queue/delivery-stats | Pending and delivered events |
| POST | /jobs/{id}/requeue | Reset a dead-lettered job for a fresh attempt |
| GET | /health | Database/schema reachability |

## Tests and fault-injection

Tests use a PostgreSQL service with unique per-test schemas; they do not truncate application data. Use a disposable database. GitHub Actions runs the integration suite against PostgreSQL 16.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
# If using local Compose database:
export TEST_DATABASE_URL=postgresql://queue:queue_dev_only@127.0.0.1:5433/jobqueue
python -m pytest -q
python chaos_test.py
```

The suite exercises retry limits, stale and expired lease fencing, lease renewal, concurrent claiming, idempotency conflicts, retry delay, and the HTTP interface. Two real subprocess exits exercise transactional boundaries:

1. A worker exits after inserting intent and marking completion but *before commit*. PostgreSQL rolls back both changes; lease expiry permits recovery.
2. A dispatcher exits *after* the independent demo receiver commits but before marking delivery. The stable event ID prevents duplicate durable receipt when dispatch repeats.

The receiver and outbox are separate transactions in the same PostgreSQL database for a controlled demonstration. With a remote non-idempotent provider, a crash between provider success and acknowledgement cannot be solved by this database alone. A production relay needs provider-side idempotency, bounded request timeouts, leased delivery, per-event retry/dead-letter handling and monitoring. A production deployment also needs authenticated endpoints, proper secrets, telemetry, migrations, backups/failover, and load testing. There is no strict global FIFO or availability guarantee across PostgreSQL failures.

## Repository map

- `schema.sql` – state, indexes, durable outbox and demo receiver
- `producer.py` – idempotent enqueue
- `worker.py` – fenced claims, retries and atomic completion
- `reaper.py` – expired-lease recovery
- `effects.py`, `dispatcher.py` – outbox and idempotent receiver
- `api.py` – job/status/health HTTP API
- `tests/`, `chaos_test.py` – integration and process-crash tests
- `compose.yaml`, `Dockerfile` – reproducible local services
