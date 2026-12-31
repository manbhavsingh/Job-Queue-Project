"""Exercise the running Compose stack; local demo endpoints only."""
import json
import os
import time
import urllib.request
import uuid

BASE = os.environ.get("QUEUE_DEMO_URL", "http://127.0.0.1:8000").rstrip("/")

def request(path, data=None):
    req = urllib.request.Request(BASE + path, data=None if data is None else json.dumps(data).encode(),
                                 headers={"Content-Type":"application/json"})
    with urllib.request.urlopen(req, timeout=3) as response:
        return json.load(response)

def wait_for(fn, timeout=60):
    last = None
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            last = fn()
            if last:
                return last
        except OSError as e:
            last = e
        time.sleep(0.5)
    raise AssertionError(f"Timed out: {last}")

def main():
    wait_for(lambda: request("/health").get("status") == "ok")
    with urllib.request.urlopen(BASE, timeout=3) as page:
        assert b"Queue Operations" in page.read()
    body={"idempotency_key":str(uuid.uuid4()),"job_type":"send_email","payload":{"to":"smoke@example.invalid"}}
    job_id=request("/jobs",body)["job_id"]
    assert request("/jobs",body)["job_id"]==job_id
    def delivered():
        job=request(f"/jobs/{job_id}")
        return job if job["delivery_status"]=="delivered" else None
    job=wait_for(delivered)
    assert job["status"]=="completed" and job["attempts"]==1
    print(f"Compose smoke test passed: job {job_id} completed and delivered once to demo sink.")

if __name__ == "__main__":
    main()
