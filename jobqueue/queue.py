"""PostgreSQL-backed job queue with at-least-once delivery."""
import os
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Json

DSN = os.getenv("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  id BIGSERIAL PRIMARY KEY,
  kind TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}',
  key TEXT UNIQUE,
  status TEXT NOT NULL DEFAULT 'queued',   -- queued | running | done | dead
  attempts INT NOT NULL DEFAULT 0,
  max_attempts INT NOT NULL DEFAULT 5,
  run_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  lease_until TIMESTAMPTZ,
  worker TEXT,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (run_at, id) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS jobs_leased ON jobs (lease_until) WHERE status = 'running';
"""

def connect():
    return psycopg.connect(DSN, autocommit=True, row_factory=dict_row)

def init(db):
    db.execute(SCHEMA)

def submit(db, kind, payload=None, key=None, max_attempts=5):
    """Return the job id. The same key always returns the same job."""
    return db.execute(
        """INSERT INTO jobs (kind, payload, key, max_attempts) VALUES (%s, %s, %s, %s)
           ON CONFLICT (key) DO UPDATE SET key = EXCLUDED.key RETURNING id""",
        (kind, Json(payload or {}), key, max_attempts)).fetchone()["id"]

def get(db, job_id):
    return db.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()

def reap(db):
    """Recover jobs whose worker stopped sending heartbeats."""
    db.execute(
        """UPDATE jobs SET
             status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
             error = 'lease expired', worker = NULL, lease_until = NULL, run_at = now()
           WHERE id IN (SELECT id FROM jobs WHERE status = 'running' AND lease_until < now()
                        FOR UPDATE SKIP LOCKED)""")

def claim(db, worker, lease=30.0):
    return db.execute(
        """UPDATE jobs SET status = 'running', worker = %s, attempts = attempts + 1,
             started_at = now(), lease_until = now() + make_interval(secs => %s)
           WHERE id = (SELECT id FROM jobs WHERE status = 'queued' AND run_at <= now()
                       ORDER BY run_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
           RETURNING *""", (worker, lease)).fetchone()

# The worker and attempts checks stop a stale worker overwriting a newer attempt.
OWNED = "id = %s AND worker = %s AND attempts = %s AND status = 'running'"

def _owner(job):
    return (job["id"], job["worker"], job["attempts"])

def heartbeat(db, job, lease=30.0):
    return db.execute(
        f"UPDATE jobs SET lease_until = now() + make_interval(secs => %s) WHERE {OWNED}",
        (lease, *_owner(job))).rowcount == 1

def complete(db, job):
    return db.execute(
        f"UPDATE jobs SET status = 'done', finished_at = now(), lease_until = NULL WHERE {OWNED}",
        _owner(job)).rowcount == 1

def fail(db, job, error, base=1.0):
    """Retry with exponential backoff, or move to the dead-letter state."""
    status = "dead" if job["attempts"] >= job["max_attempts"] else "queued"
    delay = base * 2 ** (job["attempts"] - 1)
    return db.execute(
        f"""UPDATE jobs SET status = %s, error = %s, worker = NULL, lease_until = NULL,
              run_at = now() + make_interval(secs => %s) WHERE {OWNED}""",
        (status, error, delay, *_owner(job))).rowcount == 1
