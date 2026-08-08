"""
api.py — thin HTTP layer over the queue. Run with:
    uvicorn api:app --reload --port 8000

Endpoints:
    POST /jobs          submit a job (idempotency_key required)
    GET  /jobs/{id}      check status/result
    GET  /queue/stats    counts by status (pending/processing/completed/dead_letter)
    POST /jobs/{id}/requeue   manually move a dead-lettered job back to pending
"""
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import psycopg2
import psycopg2.extras
import json

import producer

DSN = "dbname=jobqueue host=localhost"
app = FastAPI(title="Job Queue API")


def get_conn():
    return psycopg2.connect(DSN, cursor_factory=psycopg2.extras.RealDictCursor)


class SubmitRequest(BaseModel):
    idempotency_key: str
    job_type: str
    payload: dict


@app.post("/jobs")
def submit(req: SubmitRequest):
    job_id = producer.submit_job(req.idempotency_key, req.job_type, req.payload)
    return {"job_id": job_id}


@app.get("/jobs/{job_id}")
def get_job(job_id: int):
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(
            "SELECT id, status, attempts, result, last_error FROM jobs WHERE id=%s",
            (job_id,),
        )
        row = cur.fetchone()
    conn.close()
    if row is None:
        raise HTTPException(404, "job not found")
    return row


@app.get("/queue/stats")
def stats():
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute("SELECT status, count(*) FROM jobs GROUP BY status")
        rows = cur.fetchall()
    conn.close()
    return {r["status"]: r["count"] for r in rows}


@app.post("/jobs/{job_id}/requeue")
def requeue(job_id: int):
    conn = get_conn()
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE jobs SET status='pending', attempts=0, last_error=NULL
            WHERE id=%s AND status='dead_letter'
            RETURNING id
            """,
            (job_id,),
        )
        row = cur.fetchone()
    conn.commit()
    conn.close()
    if row is None:
        raise HTTPException(400, "job not dead_letter or not found")
    return {"requeued": job_id}
