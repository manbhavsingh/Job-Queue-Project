"""
worker.py — pulls a job, leases it, processes it, marks it done.

THE CORE QUERY (claim_job) is the answer to: "how do multiple workers
avoid picking the same job?"

    SELECT * FROM jobs
    WHERE status = 'pending'
    ORDER BY created_at
    FOR UPDATE SKIP LOCKED
    LIMIT 1

- FOR UPDATE takes a row lock on the candidate row inside a transaction.
- SKIP LOCKED means: if another worker's transaction already has that row
  locked, don't wait for it and don't error — just skip to the next row.

Without SKIP LOCKED, concurrent workers would either (a) block each other
(bad for throughput) or (b) both read the same 'pending' row before either
commits, and both would try to process it (double processing).
"""
import os
import time
import random
import psycopg2
import psycopg2.extras
import json
import socket
import uuid

import effects

DSN = "dbname=jobqueue host=localhost"
LEASE_SECONDS = 15
WORKER_ID = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"
OUTBOX_FILE = "outbox.log"  # stands in for "the real world" (an email actually sent)

# For the chaos test: if set, the worker performs the real side effect,
# then hard-kills itself BEFORE marking the job completed — simulating a
# crash at the worst possible moment.
CRASH_AFTER_EFFECT = os.environ.get("CRASH_AFTER_EFFECT") == "1"


def get_conn():
    conn = psycopg2.connect(DSN)
    conn.autocommit = False
    return conn


def claim_job(conn):
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT id, idempotency_key, job_type, payload, attempts, max_attempts
            FROM jobs
            WHERE status = 'pending'
            ORDER BY created_at
            FOR UPDATE SKIP LOCKED
            LIMIT 1
            """
        )
        job = cur.fetchone()
        if job is None:
            conn.commit()
            return None

        cur.execute(
            """
            UPDATE jobs
            SET status = 'processing',
                locked_by = %s,
                lease_expires_at = now() + interval '%s seconds',
                attempts = attempts + 1,
                updated_at = now()
            WHERE id = %s
            """,
            (WORKER_ID, LEASE_SECONDS, job["id"]),
        )
        conn.commit()
        return job


def complete_job(conn, job_id, result):
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = 'completed',
                result = %s,
                locked_by = NULL,
                lease_expires_at = NULL,
                updated_at = now()
            WHERE id = %s
            """,
            (json.dumps(result), job_id),
        )
    conn.commit()


def fail_job(conn, job_id, attempts, max_attempts, error):
    new_status = "dead_letter" if attempts >= max_attempts else "pending"
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs
            SET status = %s,
                locked_by = NULL,
                lease_expires_at = NULL,
                last_error = %s,
                updated_at = now()
            WHERE id = %s
            """,
            (new_status, str(error), job_id),
        )
    conn.commit()


def process(conn, job):
    """The actual 'business logic', now routed through the idempotent
    effects layer so redelivery can never cause a duplicate side effect."""
    print(f"[{WORKER_ID}] processing job {job['id']} ({job['job_type']}) "
          f"attempt {job['attempts']}")

    claimed = effects.try_claim_effect(conn, job["id"])
    if not claimed:
        print(f"[{WORKER_ID}] job {job['id']} effect already applied "
              f"by a previous attempt — skipping side effect, just ack-ing")
        return {"status": "sent", "deduped": True}

    # --- this block is "the real world": sending an email, charging a
    # card, whatever. It runs AT MOST ONCE per job, guaranteed by the
    # try_claim_effect() call above. ---
    time.sleep(random.uniform(0.3, 0.8))
    with open(OUTBOX_FILE, "a") as f:
        f.write(f"{job['id']} {job['payload']['to']}\n")

    if CRASH_AFTER_EFFECT:
        print(f"[{WORKER_ID}] *** SIMULATING CRASH after side effect, "
              f"before ack (job {job['id']}) ***")
        os._exit(1)  # hard kill, no cleanup, no commit — worst case

    if random.random() < 0.2 and not CRASH_AFTER_EFFECT:
        raise RuntimeError("simulated transient failure")
    return {"status": "sent", "deduped": False}


def run(max_jobs=None):
    conn = get_conn()
    effects.ensure_effects_table(conn)
    done = 0
    while max_jobs is None or done < max_jobs:
        job = claim_job(conn)
        if job is None:
            print(f"[{WORKER_ID}] no jobs available, exiting")
            break
        try:
            result = process(conn, job)
            complete_job(conn, job["id"], result)
            print(f"[{WORKER_ID}] completed job {job['id']}")
        except Exception as e:
            fail_job(conn, job["id"], job["attempts"], job["max_attempts"], e)
            print(f"[{WORKER_ID}] job {job['id']} failed: {e}")
        done += 1
    conn.close()


if __name__ == "__main__":
    run()
