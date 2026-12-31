import pytest
import producer
import worker
import reaper
import psycopg2

def query(conn, statement, args=()):
    with conn, conn.cursor() as cur:
        cur.execute(statement, args)
        return cur.fetchall() if cur.description else None

def submit(key="job", payload=None, max_attempts=5):
    job_id = producer.submit_job(key, "send_email", payload or {"to":"demo@example.invalid"})
    return job_id

def expire(conn, job_id):
    query(conn, "UPDATE jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=%s", (job_id,))
    assert reaper.reap_once(conn) == 1

def test_attempt_returned_matches_committed_attempt(db):
    job_id = submit()
    job = worker.claim_job(db)
    assert job["id"] == job_id
    assert job["attempts"] == 1

def test_same_key_with_different_payload_must_be_rejected(db):
    submit()
    with pytest.raises(ValueError):
        submit(payload={"to":"different@example.invalid"})

def test_stale_worker_cannot_complete_reclaimed_job(db):
    job_id = submit()
    first = worker.claim_job(db)
    expire(db, job_id)
    second = worker.claim_job(db)
    assert second["attempts"] == 2
    assert not worker.complete_job(db, job_id, {"test":True}, lease_token=first.get("lease_token"))
    assert query(db, "SELECT status FROM jobs WHERE id=%s", (job_id,)) == [("processing",)]

def test_expired_lease_blocks_completion_even_before_reaper(db):
    job_id = submit()
    job = worker.claim_job(db)
    query(db, "UPDATE jobs SET lease_expires_at=clock_timestamp()-interval '1 sec' WHERE id=%s", (job_id,))
    assert not worker.complete_job(db, job_id, {"test":True}, lease_token=job.get("lease_token"))
    assert query(db, "SELECT status FROM jobs WHERE id=%s", (job_id,)) == [("processing",)]

def test_exhaustion_on_first_failed_attempt(db):
    job_id = submit()
    query(db, "UPDATE jobs SET max_attempts=1 WHERE id=%s", (job_id,))
    job = worker.claim_job(db)
    assert worker.fail_job(db, job_id, job["attempts"], job["max_attempts"], "boom", lease_token=job.get("lease_token"))
    assert query(db, "SELECT status,attempts FROM jobs WHERE id=%s", (job_id,)) == [("dead_letter",1)]

def test_completion_persists_outbox_atomically(db):
    job_id = submit()
    job = worker.claim_job(db)
    assert worker.complete_job(db, job_id, {"status":"queued"}, lease_token=job.get("lease_token"))
    assert query(db, "SELECT status FROM jobs WHERE id=%s", (job_id,)) == [("completed",)]
    assert query(db, "SELECT job_id,payload->>'to',delivered_at IS NULL FROM job_outbox", ()) == [(job_id,"demo@example.invalid",True)]
