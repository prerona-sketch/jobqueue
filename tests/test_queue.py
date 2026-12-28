import time
from concurrent.futures import ThreadPoolExecutor
import pytest
from fastapi.testclient import TestClient
from jobqueue import queue as q
from jobqueue.api import app
from jobqueue.worker import run_one

@pytest.fixture
def db():
    """Empties the jobs table: point DATABASE_URL at a test database."""
    with q.connect() as c:
        q.init(c)
        c.execute("TRUNCATE jobs")
        yield c

def test_idempotent_submit(db):
    assert q.submit(db, "sleep", key="a") == q.submit(db, "sleep", key="a")

def test_no_double_claim(db):
    for _ in range(200):
        q.submit(db, "sleep")
    def drain(n):
        got = []
        with q.connect() as c:
            while job := q.claim(c, f"w{n}"):
                got.append(job["id"])
        return got
    with ThreadPoolExecutor(8) as pool:
        ids = sum(pool.map(drain, range(8)), [])
    assert len(ids) == len(set(ids)) == 200

def test_backoff_then_dead(db):
    i = q.submit(db, "boom", max_attempts=2)
    run_one(db, "w")
    assert q.get(db, i)["status"] == "queued"
    assert q.claim(db, "w") is None          # still backing off
    db.execute("UPDATE jobs SET run_at = now()")
    run_one(db, "w")
    assert q.get(db, i)["status"] == "dead"

def test_expired_lease_recovers_and_fences_stale_worker(db):
    q.submit(db, "sleep")
    old = q.claim(db, "old", lease=0.1)
    time.sleep(0.2)
    q.reap(db)
    new = q.claim(db, "new")
    assert not q.complete(db, old)
    assert q.complete(db, new)

def test_heartbeat_keeps_long_job(db):
    i = q.submit(db, "sleep", {"seconds": 1})
    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(lambda: run_one(q.connect(), "w", lease=0.4))
        time.sleep(0.7)
        q.reap(db)
        f.result()
    assert q.get(db, i)["status"] == "done" and q.get(db, i)["attempts"] == 1

def test_api(db):
    with TestClient(app) as c:
        i = c.post("/jobs", json={"kind": "sleep"}).json()["id"]
        assert c.get(f"/jobs/{i}").json()["status"] == "queued"
        assert c.post("/jobs", json={"kind": "nope"}).status_code == 400
        assert c.get("/jobs/0").status_code == 404
