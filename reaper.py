"""
reaper.py — recovers jobs whose lease expired because the worker crashed
(or hung) before finishing.

Run this as a separate background process/cron. It's the piece that makes
the system self-healing instead of requiring a human to notice stuck jobs.
"""
import time
import psycopg2

DSN = "dbname=jobqueue host=localhost"
POLL_INTERVAL = 5


def reap_once(conn):
    with conn.cursor() as cur:
        # Any 'processing' job whose lease has expired is assumed abandoned.
        # If it still has attempts left, put it back to 'pending' so a
        # (possibly different) worker can pick it up. Otherwise dead-letter it.
        cur.execute(
            """
            UPDATE jobs
            SET status = CASE
                    WHEN attempts >= max_attempts THEN 'dead_letter'
                    ELSE 'pending'
                END,
                locked_by = NULL,
                lease_expires_at = NULL,
                last_error = 'lease expired - worker presumed dead',
                updated_at = now()
            WHERE status = 'processing'
              AND lease_expires_at < now()
            RETURNING id, status
            """
        )
        recovered = cur.fetchall()
    conn.commit()
    for job_id, new_status in recovered:
        print(f"[reaper] job {job_id} -> {new_status} (lease expired)")
    return len(recovered)


def run():
    conn = psycopg2.connect(DSN)
    print("[reaper] started, polling every", POLL_INTERVAL, "s")
    while True:
        n = reap_once(conn)
        if n == 0:
            print("[reaper] nothing to reap")
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    run()
