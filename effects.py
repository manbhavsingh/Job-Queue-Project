"""Transactional outbox write and demo receiver; no real external side effects."""
import json
import uuid
from contextlib import closing
from db import connect

def enqueue_effect(cur, job_id, job_type, payload):
    """Caller owns the transaction; never commit the intent independently."""
    event_id = str(uuid.uuid4())
    cur.execute("""
        INSERT INTO job_outbox (job_id,event_id,job_type,payload)
        VALUES (%s,%s,%s,%s)
    """, (job_id, event_id, job_type, json.dumps(payload)))
    return event_id

def deliver_to_demo_receiver(event):
    """Independent commit; duplicate event IDs do not repeat the simulated effect."""
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            INSERT INTO demo_deliveries (event_id,job_id,job_type,payload)
            VALUES (%s,%s,%s,%s) ON CONFLICT (event_id) DO NOTHING
        """, (event["event_id"], event["job_id"], event["job_type"], json.dumps(event["payload"])))
