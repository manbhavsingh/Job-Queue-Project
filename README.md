# Distributed Job Queue with Exactly-Once Semantics

A job queue built on PostgreSQL that survives worker crashes and guarantees
each job's side effect runs **at most once and at least once — i.e.
effectively exactly once** — even when workers die mid-job or jobs get
redelivered.

## Why this exists

Real "exactly-once delivery" is impossible in a distributed system (you
can't atomically do work AND tell someone about it across a network that
can fail in between). Every system that claims exactly-once is really
doing: **at-least-once delivery + idempotent processing + deduplication**.
This project demonstrates all three layers explicitly instead of hiding
them behind a library.

## Architecture

```
producer.py  →  [ jobs table (Postgres) ]  ←→  worker.py (N instances)
                        ↑                            ↓
                    reaper.py                   effects.py
                 (recovers stuck jobs)      (idempotent side effects)

api.py  →  HTTP layer over the same tables (submit / status / requeue)
```

There is no message broker (no Kafka/RabbitMQ/Redis). PostgreSQL itself
is the broker, using row locks as the coordination primitive. This is a
legitimate, widely-used pattern (Rails' Solid Queue, GoodJob, and many
production systems work exactly this way) and it's easier to reason
about and defend than a black-box broker.

## The three layers of "exactly-once", and where each lives

| Problem | Mechanism | File |
|---|---|---|
| Duplicate **submission** (client retries a request) | `idempotency_key UNIQUE` + `ON CONFLICT DO NOTHING` | `producer.py`, `schema.sql` |
| Duplicate **pickup** (two workers grab the same job) | `SELECT ... FOR UPDATE SKIP LOCKED` | `worker.py: claim_job()` |
| **Crash recovery** (worker dies mid-job) | Lease (`lease_expires_at`) + background reaper | `reaper.py` |
| Duplicate **side effect** (job redelivered after crash) | Idempotent effect claim table | `effects.py` |
| Poison jobs (always fail) | `attempts >= max_attempts` → `dead_letter` | `worker.py`, `reaper.py` |

## Files

- `schema.sql` — table + indexes
- `producer.py` — submits jobs idempotently
- `worker.py` — claims, processes, completes/fails jobs
- `reaper.py` — background process that recovers jobs from dead workers
- `effects.py` — the idempotent side-effect layer (the real "exactly-once")
- `chaos_test.py` — **kills a worker mid-job on purpose** and proves the
  side effect still only happened once
- `api.py` — FastAPI wrapper: `POST /jobs`, `GET /jobs/{id}`,
  `GET /queue/stats`, `POST /jobs/{id}/requeue`

## Running it

```bash
psql -d jobqueue -f schema.sql
python3 producer.py          # submit some jobs
python3 worker.py &          # run one or more workers
python3 reaper.py &          # background recovery loop
python3 chaos_test.py        # prove exactly-once under a simulated crash
uvicorn api:app --port 8000  # HTTP API
```

## Design decisions

- **Why Postgres instead of Kafka/SQS/Redis?** Fewer moving parts, ACID
  transactions give you locking + state changes atomically for free, and
  `SKIP LOCKED` was purpose-built by Postgres for this exact queue pattern.
  Trade-off: doesn't scale to Kafka's throughput, and polling has more
  latency than a push-based broker. Kafka/SQS would make more sense at a
  scale where a single Postgres instance can't take the write load.
- **Why a lease instead of "workers report their own crash"?** A crashed
  worker can't report anything — that's what makes it a crash. The lease
  is a timeout owned by the *system*, not the worker, so recovery doesn't
  depend on the failed component doing anything right.
- **Why is the effects table separate from the jobs table?** Because the
  crash can happen in the gap *between* "did the work" and "marked job
  done" — those two things are not atomic across a process crash. A
  separate claim step that happens *before* the real work, with its own
  commit, is what closes that gap.
- **What's NOT handled:** poison-message storms, priority queues,
  exactly-once *ordering* (this only guarantees each job runs once, not
  that jobs run in a strict global order), and horizontal scaling past
  what one Postgres primary can take (would need partitioning/sharding
  the jobs table, or migrating to a log-based broker).
