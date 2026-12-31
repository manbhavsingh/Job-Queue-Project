"""Run the two hard-crash integration tests in an isolated test schema.

Usage: TEST_DATABASE_URL=postgresql://... python chaos_test.py
No production database and no actual email/payment calls.
"""
import os
import subprocess
import sys

if __name__ == "__main__":
    if not os.environ.get("TEST_DATABASE_URL"):
        raise SystemExit("Set TEST_DATABASE_URL to a disposable database; refusing to use DATABASE_URL.")
    raise SystemExit(subprocess.call([
        sys.executable, "-m", "pytest", "-q", "-s", "tests/test_queue.py", "-k",
        "worker_crash_before_commit or dispatch_crash_after_sink_commit"
    ]))
