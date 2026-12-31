"""Claim jobs using SKIP LOCKED and acknowledge only while owning the live lease."""
import argparse
import json
import os
import socket
import time
import uuid
from contextlib import closing
import psycopg2.extras
from db import connect
import effects

LEASE_SECONDS = 15
WORKER_ID = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"

def claim_job(conn, *, lease_seconds=LEASE_SECONDS):
    if lease_seconds <= 0:
        raise ValueError("lease must be positive")
    with conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            WITH candidate AS (
                SELECT id FROM jobs WHERE status='pending'
                  AND available_at <= clock_timestamp() AND attempts < max_attempts
                ORDER BY available_at,id FOR UPDATE SKIP LOCKED LIMIT 1
            )
            UPDATE jobs j SET status='processing', locked_by=%s, lease_token=%s,
                lease_expires_at=clock_timestamp()+(%s * interval '1 second'),
                attempts=j.attempts+1, updated_at=clock_timestamp()
            FROM candidate WHERE j.id=candidate.id
            RETURNING j.id,j.idempotency_key,j.job_type,j.payload,j.attempts,
                      j.max_attempts,j.lease_token,j.lease_expires_at
        """, (WORKER_ID, str(uuid.uuid4()), lease_seconds))
        return cur.fetchone()

def renew_lease(conn, job_id, lease_token, *, lease_seconds=LEASE_SECONDS):
    if lease_seconds <= 0:
        raise ValueError("lease must be positive")
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE jobs SET lease_expires_at=GREATEST(lease_expires_at,
                clock_timestamp()+(%s * interval '1 second')), updated_at=clock_timestamp()
            WHERE id=%s AND status='processing' AND lease_token=%s
              AND lease_expires_at > clock_timestamp()
        """, (lease_seconds, job_id, lease_token))
        return cur.rowcount == 1

def complete_job(conn, job_id, result, *, lease_token, crash_before_commit=False):
    """Atomically record the effect intent and finish the job; False = stale lease."""
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE jobs SET status='completed',result=%s,locked_by=NULL,
                lease_token=NULL,lease_expires_at=NULL,last_error=NULL,updated_at=clock_timestamp()
            WHERE id=%s AND status='processing' AND lease_token=%s
              AND lease_expires_at > clock_timestamp()
            RETURNING job_type,payload
        """, (json.dumps(result), job_id, lease_token))
        row = cur.fetchone()
        if row is None:
            return False
        effects.enqueue_effect(cur, job_id, row[0], row[1])
        if crash_before_commit:
            os._exit(91)  # Only selected explicitly by fault-injection CLI.
        return True

def fail_job(conn, job_id, attempts, max_attempts, error, *, lease_token):
    """Use committed attempts from the row; stale workers cannot modify it."""
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE jobs SET status=CASE WHEN attempts>=max_attempts
                    THEN 'dead_letter' ELSE 'pending' END,
                available_at=clock_timestamp()+(LEAST(60, power(2, attempts-1)) * interval '1 second'),
                locked_by=NULL,lease_token=NULL,lease_expires_at=NULL,
                last_error=%s,updated_at=clock_timestamp()
            WHERE id=%s AND status='processing' AND lease_token=%s
              AND lease_expires_at > clock_timestamp()
        """, (str(error)[:1000], job_id, lease_token))
        return cur.rowcount == 1

def process(job):
    # Pure work: no irreversible external side effects here.
    if job["job_type"] == "send_email":
        if not isinstance(job["payload"].get("to"), str) or not job["payload"]["to"].strip():
            raise ValueError("send_email requires a nonblank 'to'")
    elif job["job_type"] != "echo":
        raise ValueError("unsupported job type: " + job["job_type"])
    return {"status": "effect_queued"}

def run(max_jobs=None, *, watch=False, crash_point=None):
    done = 0
    with closing(connect()) as conn:
        while max_jobs is None or done < max_jobs:
            job = claim_job(conn)
            if job is None:
                if watch:
                    time.sleep(0.5)
                    continue
                break
            try:
                result = process(job)
                if complete_job(conn, job["id"], result, lease_token=job["lease_token"],
                                crash_before_commit=crash_point == "before-commit"):
                    print(f"[{WORKER_ID}] completed {job['id']}", flush=True)
                else:
                    print(f"[{WORKER_ID}] lost lease {job['id']}", flush=True)
            except Exception as exc:
                conn.rollback()
                fail_job(conn, job["id"], job["attempts"], job["max_attempts"], exc,
                         lease_token=job["lease_token"])
                print(f"[{WORKER_ID}] failed {job['id']}: {exc}", flush=True)
            done += 1
    return done

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true", help="poll continuously")
    parser.add_argument("--max-jobs", type=int)
    parser.add_argument("--crash-point", choices=["before-commit"], help="DEMO only: hard exit before ACK/outbox commit")
    args = parser.parse_args()
    run(args.max_jobs, watch=args.watch, crash_point=args.crash_point)
