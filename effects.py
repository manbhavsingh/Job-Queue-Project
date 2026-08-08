"""
effects.py — this is the piece that ACTUALLY delivers "exactly-once" side
effects, not just exactly-once job scheduling.

The scary scenario this defends against:
    1. Worker claims job, does the real work (e.g. sends an email, charges
       a card, writes a row somewhere).
    2. Worker crashes/network-partitions BEFORE it can UPDATE jobs SET
       status='completed'.
    3. Lease expires, reaper puts the job back to 'pending'.
    4. A different worker picks it up and does the work AGAIN.

Without this table, step 4 = duplicate email / duplicate charge, even
though every lock/lease mechanism worked "correctly". This is why real
systems separate "job scheduling exactly-once" (easy-ish) from
"side-effect exactly-once" (this table).

Pattern: before performing any side effect, atomically claim an
"effect record" keyed by job id. If the claim fails (row already exists),
someone already did the work — skip it and just move the job to completed.
"""
import psycopg2

EFFECTS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS job_effects (
    job_id      BIGINT PRIMARY KEY REFERENCES jobs(id),
    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def ensure_effects_table(conn):
    with conn.cursor() as cur:
        cur.execute(EFFECTS_TABLE_SQL)
    conn.commit()


def try_claim_effect(conn, job_id) -> bool:
    """Returns True if this call is the one that gets to perform the
    real side effect. Returns False if it was already applied before."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO job_effects (job_id) VALUES (%s)
            ON CONFLICT (job_id) DO NOTHING
            RETURNING job_id
            """,
            (job_id,),
        )
        claimed = cur.fetchone() is not None
    conn.commit()
    return claimed
