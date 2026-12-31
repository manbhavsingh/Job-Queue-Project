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

def test_duplicate_submit_returns_original(db):
    assert submit() == submit()
    assert query(db, "SELECT count(*) FROM jobs") == [(1,)]

def test_reclaim_same_worker_has_unique_token(db):
    job_id = submit()
    before = worker.claim_job(db)
    expire(db, job_id)
    after = worker.claim_job(db)
    assert before["lease_token"] != after["lease_token"]
    assert not worker.fail_job(db, job_id, before["attempts"], before["max_attempts"], "stale", lease_token=before["lease_token"])
    assert worker.complete_job(db, job_id, {"status":"queued"}, lease_token=after["lease_token"])

def test_competing_claims_do_not_duplicate(db):
    from concurrent.futures import ThreadPoolExecutor
    import os
    from contextlib import closing
    for i in range(24):
        submit(f"job-{i}")
    def claim_all(_):
        with closing(psycopg2.connect(os.environ["DATABASE_URL"])) as conn:
            ids = []
            while (job := worker.claim_job(conn)):
                ids.append(job["id"])
            return ids
    with ThreadPoolExecutor(max_workers=4) as pool:
        ids = sum(pool.map(claim_all, range(4)), [])
    assert len(ids) == len(set(ids)) == 24

def test_retry_is_delayed_until_available(db):
    job_id = submit()
    job = worker.claim_job(db)
    assert worker.fail_job(db, job_id, job["attempts"], job["max_attempts"], "transient", lease_token=job["lease_token"])
    assert worker.claim_job(db) is None
    query(db, "UPDATE jobs SET available_at=clock_timestamp()-interval '1 second' WHERE id=%s", (job_id,))
    assert worker.claim_job(db)["attempts"] == 2

def test_heartbeat_extends_only_current_live_lease(db):
    job_id = submit()
    job = worker.claim_job(db)
    old = query(db, "SELECT lease_expires_at FROM jobs WHERE id=%s", (job_id,))[0][0]
    assert worker.renew_lease(db, job_id, job["lease_token"], lease_seconds=60)
    assert query(db, "SELECT lease_expires_at FROM jobs WHERE id=%s", (job_id,))[0][0] > old
    expire(db, job_id)
    assert not worker.renew_lease(db, job_id, job["lease_token"])

def test_worker_crash_before_commit_rolls_back_intent_and_ack(db):
    import subprocess, sys
    job_id = submit()
    crashed = subprocess.run([sys.executable,"worker.py","--max-jobs","1","--crash-point","before-commit"],timeout=20)
    assert crashed.returncode == 91
    assert query(db, "SELECT status FROM jobs WHERE id=%s",(job_id,)) == [("processing",)]
    assert query(db, "SELECT count(*) FROM job_outbox") == [(0,)]
    expire(db,job_id)
    subprocess.run([sys.executable,"worker.py","--max-jobs","1"],check=True,timeout=20)
    assert query(db, "SELECT status,attempts FROM jobs WHERE id=%s",(job_id,)) == [("completed",2)]
    assert query(db, "SELECT count(*) FROM job_outbox") == [(1,)]

def test_dispatch_crash_after_sink_commit_is_idempotent(db):
    import subprocess, sys
    import dispatcher
    job_id = submit()
    job = worker.claim_job(db)
    assert worker.complete_job(db,job_id,{"status":"queued"},lease_token=job["lease_token"])
    crashed = subprocess.run([sys.executable,"dispatcher.py","--once","--crash-after-delivery"],timeout=20)
    assert crashed.returncode == 92
    assert query(db, "SELECT count(*) FROM demo_deliveries") == [(1,)]
    assert query(db, "SELECT delivered_at IS NULL FROM job_outbox") == [(True,)]
    assert dispatcher.dispatch_once() is True
    assert dispatcher.dispatch_once() is False
    assert query(db, "SELECT count(*) FROM demo_deliveries") == [(1,)]
    assert query(db, "SELECT delivered_at IS NOT NULL FROM job_outbox") == [(True,)]

def test_api_submission_conflict_and_delivery_status(db):
    from fastapi.testclient import TestClient
    import api, dispatcher
    with TestClient(api.app) as client:
        body={"idempotency_key":"api","job_type":"send_email","payload":{"to":"demo@example.invalid"}}
        first=client.post("/jobs",json=body)
        assert first.status_code == 200
        id_=first.json()["job_id"]
        assert client.post("/jobs",json=body).json()["job_id"] == id_
        assert client.post("/jobs",json={**body,"payload":{"to":"other@example.invalid"}}).status_code==409
        assert client.get(f"/jobs/{id_}").json()["delivery_status"] == "not_queued"
        assert client.post("/jobs",json={**body,"idempotency_key":"bad","max_attempts":0}).status_code==422
        worker.run(max_jobs=1)
        assert client.get(f"/jobs/{id_}").json()["delivery_status"] == "pending"
        assert dispatcher.dispatch_once()
        assert client.get(f"/jobs/{id_}").json()["delivery_status"] == "delivered"
        assert client.get("/health").status_code==200
        assert client.get("/queue/stats").json()["completed"]==1

def test_dead_letter_requeue_clears_lease_and_has_fresh_token(db):
    from fastapi.testclient import TestClient
    import api
    job_id=submit()
    query(db,"UPDATE jobs SET max_attempts=1 WHERE id=%s",(job_id,))
    first=worker.claim_job(db)
    expire(db,job_id)
    assert query(db,"SELECT status FROM jobs WHERE id=%s",(job_id,))==[("dead_letter",)]
    with TestClient(api.app) as client:
        assert client.post(f"/jobs/{job_id}/requeue").status_code==200
    second=worker.claim_job(db)
    assert second["attempts"]==1 and second["lease_token"]!=first["lease_token"]
    assert not worker.complete_job(db,job_id,{},lease_token=first["lease_token"])

def test_dashboard_and_recent_jobs_filter(db):
    from fastapi.testclient import TestClient
    import api
    first=submit("first")
    second=submit("second")
    worker.run(max_jobs=1)
    with TestClient(api.app) as client:
        page=client.get("/")
        assert page.status_code==200
        assert "Queue Operations" in page.text
        assert client.get("/jobs",params={"limit":1}).json()[0]["id"]==second
        assert [row["id"] for row in client.get("/jobs",params={"status":"completed"}).json()]==[first]
        assert client.get("/jobs",params={"limit":0}).status_code==422
        assert client.get("/jobs",params={"status":"invalid"}).status_code==422
