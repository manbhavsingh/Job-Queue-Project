"""Recover expired leases without modifying live jobs."""
import time
from contextlib import closing
from db import connect

def reap_once(conn):
    with conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE jobs SET status=CASE WHEN attempts>=max_attempts
                    THEN 'dead_letter' ELSE 'pending' END,
                locked_by=NULL,lease_token=NULL,lease_expires_at=NULL,
                available_at=clock_timestamp(),last_error='lease expired',
                updated_at=clock_timestamp()
            WHERE status='processing' AND lease_expires_at <= clock_timestamp()
            RETURNING id,status
        """)
        recovered = cur.fetchall()
    for job_id, status in recovered:
        print(f"[reaper] {job_id} -> {status}", flush=True)
    return len(recovered)

def run():
    with closing(connect()) as conn:
        while True:
            reap_once(conn)
            time.sleep(1)

if __name__ == "__main__":
    run()
