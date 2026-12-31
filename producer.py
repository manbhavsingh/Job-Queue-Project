"""Idempotent job submission (same key + same request = same job ID)."""
import json
from contextlib import closing
from db import connect

def submit_job(idempotency_key: str, job_type: str, payload: dict, max_attempts: int = 5) -> int:
    if not isinstance(idempotency_key, str) or not idempotency_key.strip():
        raise ValueError("idempotency_key must not be blank")
    if not isinstance(job_type, str) or not job_type.strip():
        raise ValueError("job_type must not be blank")
    if not isinstance(payload, dict) or not isinstance(max_attempts, int) or isinstance(max_attempts, bool) or not 1 <= max_attempts <= 20:
        raise ValueError("payload must be an object and max_attempts must be 1–20")
    encoded = json.dumps(payload, allow_nan=False)
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO jobs (idempotency_key, job_type, payload, max_attempts)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (idempotency_key) DO NOTHING RETURNING id
        """, (idempotency_key, job_type, encoded, max_attempts))
        row = cur.fetchone()
        if row:
            return row[0]
        cur.execute("""
            SELECT id, (job_type=%s AND payload=%s::jsonb AND max_attempts=%s)
            FROM jobs WHERE idempotency_key=%s
        """, (job_type, encoded, max_attempts, idempotency_key))
        row = cur.fetchone()
        if row is None or not row[1]:
            raise ValueError("idempotency key is already bound to a different request")
        return row[0]

if __name__ == "__main__":
    for i in range(5):
        print(submit_job(f"demo-email-{i}", "send_email", {"to": f"demo{i}@example.invalid"}))
