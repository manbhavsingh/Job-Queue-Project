"""
chaos_test.py — proves the exactly-once-effect claim end to end.

Scenario:
  1. Submit one job.
  2. Run a worker with CRASH_AFTER_EFFECT=1 as a SEPARATE PROCESS. It does
     the real side effect (writes to outbox.log), then hard-kills itself
     BEFORE marking the job completed. The job is left stuck in
     'processing' with a live lease.
  3. Force the lease to expire immediately (normally you'd just wait).
  4. Run the reaper once -> job goes back to 'pending'.
  5. Run a normal worker -> it picks the job back up, sees the effect was
     already applied, skips the real side effect, just marks it completed.
  6. Assert outbox.log has exactly ONE line for this job.
"""
import subprocess
import sys
import psycopg2
import os

DSN = "dbname=jobqueue user=postgres password=postgres host=localhost"

sys.path.insert(0, os.path.dirname(__file__))
import producer
import reaper

OUTBOX_FILE = "outbox.log"


def main():
    if os.path.exists(OUTBOX_FILE):
        os.remove(OUTBOX_FILE)

    job_id = producer.submit_job(
        idempotency_key="chaos-test-job",
        job_type="send_email",
        payload={"to": "chaos@example.com"},
    )
    print(f"submitted job {job_id}")

    print("\n--- step 1: worker will do the work, then hard-crash before ack ---")
    env = os.environ.copy()
    env["CRASH_AFTER_EFFECT"] = "1"
    subprocess.run([sys.executable, "worker.py"], env=env, cwd=os.path.dirname(__file__) or ".")

    conn = psycopg2.connect(DSN)
    with conn.cursor() as cur:
        cur.execute("SELECT status FROM jobs WHERE id=%s", (job_id,))
        status = cur.fetchone()[0]
    print(f"\njob status after crash: '{status}' (should be 'processing' — stuck)")

    print("\n--- step 2: force the lease to expire (simulating time passing) ---")
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE jobs SET lease_expires_at = now() - interval '1 second' WHERE id=%s",
            (job_id,),
        )
    conn.commit()

    print("\n--- step 3: run the reaper ---")
    reaper.reap_once(conn)

    print("\n--- step 4: a fresh worker picks the job back up ---")
    subprocess.run([sys.executable, "worker.py"], cwd=os.path.dirname(__file__) or ".")

    with conn.cursor() as cur:
        cur.execute("SELECT status, attempts FROM jobs WHERE id=%s", (job_id,))
        status, attempts = cur.fetchone()
    print(f"\nfinal job status: '{status}', attempts: {attempts}")

    with open(OUTBOX_FILE) as f:
        lines = [l for l in f.readlines() if l.startswith(f"{job_id} ")]
    print(f"\noutbox.log lines for job {job_id}: {len(lines)} (MUST be exactly 1)")
    assert len(lines) == 1, "DUPLICATE SIDE EFFECT DETECTED — bug!"
    print("\nPASSED: job was redelivered after a crash, but the real-world "
          "side effect happened exactly once.")


if __name__ == "__main__":
    main()
