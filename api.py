"""HTTP API for submit, job/delivery status, counters and dead-letter requeue."""
from contextlib import closing
from pathlib import Path
from typing import Literal
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
import psycopg2
from psycopg2.extras import RealDictCursor
from db import connect
import producer

app = FastAPI(title="Fault-Tolerant Job Queue", version="2.0")

class SubmitRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=256)
    job_type: str = Field(min_length=1, max_length=100)
    payload: dict
    max_attempts: int = Field(default=5, ge=1, le=20)

@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(Path(__file__).resolve().parent / "static" / "dashboard.html")

@app.get("/jobs")
def list_jobs(limit: int = Query(30, ge=1, le=100),
              status: Literal["pending","processing","completed","dead_letter"] | None = None):
    with closing(connect()) as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT j.id,j.job_type,j.status,j.attempts,j.max_attempts,j.updated_at,
                CASE WHEN o.job_id IS NULL THEN 'not_queued'
                     WHEN o.delivered_at IS NULL THEN 'pending' ELSE 'delivered' END AS delivery_status
            FROM jobs j LEFT JOIN job_outbox o ON o.job_id=j.id
            WHERE (%s::text IS NULL OR j.status=%s) ORDER BY j.id DESC LIMIT %s
        """, (status,status,limit))
        return cur.fetchall()

@app.post("/jobs")
def submit(req: SubmitRequest):
    try:
        job_id = producer.submit_job(req.idempotency_key, req.job_type, req.payload, req.max_attempts)
    except ValueError as exc:
        raise HTTPException(409 if "already bound" in str(exc) else 422, str(exc)) from exc
    return {"job_id": job_id}

@app.get("/jobs/{job_id}")
def get_job(job_id: int):
    with closing(connect()) as conn, conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            SELECT j.id,j.status,j.attempts,j.max_attempts,j.result,j.last_error,
                j.available_at,j.lease_expires_at,j.created_at,j.updated_at,
                CASE WHEN o.job_id IS NULL THEN 'not_queued'
                     WHEN o.delivered_at IS NULL THEN 'pending' ELSE 'delivered' END AS delivery_status,
                o.delivered_at
            FROM jobs j LEFT JOIN job_outbox o ON o.job_id=j.id WHERE j.id=%s
        """, (job_id,))
        row = cur.fetchone()
    if row is None:
        raise HTTPException(404, "job not found")
    return row

@app.get("/queue/stats")
def stats():
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SELECT status,count(*) FROM jobs GROUP BY status")
        counts = dict(cur.fetchall())
    return {status: counts.get(status,0) for status in ("pending","processing","completed","dead_letter")}

@app.get("/queue/delivery-stats")
def delivery_stats():
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FILTER (WHERE delivered_at IS NULL),count(*) FILTER (WHERE delivered_at IS NOT NULL) FROM job_outbox")
        pending, delivered = cur.fetchone()
    return {"pending":pending,"delivered":delivered}

@app.get("/health")
def health():
    try:
        with closing(connect(connect_timeout=3)) as conn, conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM jobs LIMIT 1")
    except psycopg2.Error as exc:
        raise HTTPException(503,"database unavailable or schema missing") from exc
    return {"status":"ok"}

@app.post("/jobs/{job_id}/requeue")
def requeue(job_id: int):
    with closing(connect()) as conn, conn, conn.cursor() as cur:
        cur.execute("""
            UPDATE jobs SET status='pending',attempts=0,last_error=NULL,result=NULL,
                locked_by=NULL,lease_token=NULL,lease_expires_at=NULL,
                available_at=clock_timestamp(),updated_at=clock_timestamp()
            WHERE id=%s AND status='dead_letter' RETURNING id
        """, (job_id,))
        row = cur.fetchone()
    if row is None:
        raise HTTPException(400,"job not dead_letter or not found")
    return {"requeued":job_id}
