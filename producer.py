"""
producer.py — submits jobs to the queue.

Key idea: the CALLER decides the idempotency key, not the server.
Usually it's a hash of the business operation (e.g. "send-invoice-{order_id}"),
so that retrying the SAME logical request never creates a duplicate job,
even if the producer itself crashes and retries after a network timeout.
"""
import psycopg2
import psycopg2.extras
import json

DSN = "dbname=jobqueue host=localhost"


def get_conn():
    return psycopg2.connect(DSN)


def submit_job(idempotency_key: str, job_type: str, payload: dict) -> int:
    conn = get_conn()
    try:
        with conn, conn.cursor() as cur:
            # ON CONFLICT DO NOTHING = if this idempotency_key already exists,
            # we silently skip the insert instead of erroring or duplicating.
            cur.execute(
                """
                INSERT INTO jobs (idempotency_key, job_type, payload)
                VALUES (%s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id
                """,
                (idempotency_key, job_type, json.dumps(payload)),
            )
            row = cur.fetchone()
            if row:
                return row[0]

            # Key already existed — fetch the existing job's id instead.
            cur.execute(
                "SELECT id FROM jobs WHERE idempotency_key = %s", (idempotency_key,)
            )
            return cur.fetchone()[0]
    finally:
        conn.close()


if __name__ == "__main__":
    for i in range(5):
        job_id = submit_job(
            idempotency_key=f"send-email-{i}",
            job_type="send_email",
            payload={"to": f"user{i}@example.com", "subject": "Hello"},
        )
        print(f"submitted job {job_id}")

    # Submit the SAME key again — proves no duplicate is created.
    dup_id = submit_job(
        idempotency_key="send-email-0",
        job_type="send_email",
        payload={"to": "user0@example.com", "subject": "Hello"},
    )
    print(f"resubmitted same key -> got existing job id {dup_id} (should be job 1)")
