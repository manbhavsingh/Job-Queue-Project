"""Shared connection configuration. All services use the same DATABASE_URL."""
import os
import psycopg2

def connect(**kwargs):
    dsn = os.environ.get("DATABASE_URL", "dbname=jobqueue host=localhost")
    return psycopg2.connect(dsn, **kwargs)
