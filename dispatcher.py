"""Deliver persistent outbox events to a simulated idempotent receiver."""
import argparse
import os
import time
from contextlib import closing
import psycopg2.extras
from db import connect
from effects import deliver_to_demo_receiver

def dispatch_once(*, crash_after_delivery=False):
    # Row lock serializes concurrent dispatchers for one event. This demo
    # receiver is fast and local; do not hold DB locks over slow network calls
    # in production (use renewable outbox leases and a bounded timeout).
    with closing(connect()) as conn, conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("""
            SELECT event_id,job_id,job_type,payload FROM job_outbox
            WHERE delivered_at IS NULL ORDER BY created_at,job_id
            FOR UPDATE SKIP LOCKED LIMIT 1
        """)
        event = cur.fetchone()
        if event is None:
            return False
        deliver_to_demo_receiver(event)  # its own durable transaction
        if crash_after_delivery:
            os._exit(92)  # Receiver committed; outbox acknowledgement did not.
        cur.execute("UPDATE job_outbox SET delivered_at=clock_timestamp() WHERE event_id=%s",
                    (event["event_id"],))
        return True

def run(*, watch=False):
    while True:
        try:
            found = dispatch_once()
        except Exception as exc:
            if not watch:
                raise
            print(f"[dispatcher] delivery failed; will retry: {exc}", flush=True)
            time.sleep(2)
            continue
        if not found:
            if not watch:
                break
            time.sleep(0.5)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--watch", action="store_true")
    parser.add_argument("--crash-after-delivery", action="store_true", help="DEMO only")
    args = parser.parse_args()
    if args.once or args.crash_after_delivery:
        dispatch_once(crash_after_delivery=args.crash_after_delivery)
    else:
        run(watch=args.watch)
