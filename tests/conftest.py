import os
import uuid
from pathlib import Path

import psycopg2
from psycopg2 import sql
from psycopg2.extensions import make_dsn
import pytest

ROOT = Path(__file__).resolve().parents[1]

@pytest.fixture(scope="session")
def postgres_url(tmp_path_factory):
    url = os.environ.get("TEST_DATABASE_URL")
    if url:
        yield url
        return
    try:
        import pgserver
    except ImportError:
        pytest.fail("Set TEST_DATABASE_URL to a disposable PostgreSQL database or install pgserver.")
    server = pgserver.get_server(tmp_path_factory.mktemp("postgres"), cleanup_mode="delete")
    yield server.get_uri()
    server.cleanup()

@pytest.fixture
def db(postgres_url, monkeypatch):
    schema = "test_" + uuid.uuid4().hex
    admin = psycopg2.connect(postgres_url)
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    dsn = make_dsn(postgres_url, options=f"-csearch_path={schema}")
    monkeypatch.setenv("DATABASE_URL", dsn)
    # Legacy modules snapshot their DSN at import time.
    import api, producer, reaper, worker
    for module in (api, producer, reaper, worker):
        if hasattr(module, "DSN"):
            monkeypatch.setattr(module, "DSN", dsn)
    conn = psycopg2.connect(dsn)
    try:
        with conn, conn.cursor() as cur:
            cur.execute((ROOT / "schema.sql").read_text())
        yield conn
    finally:
        conn.close()
        with admin.cursor() as cur:
            cur.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
        admin.close()
