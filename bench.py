"""Throughput and crash recovery. WARNING: empties the jobs table."""
import os, signal, subprocess, sys, time
from jobqueue import queue as q

def start(n):
    env = {**os.environ, "LEASE": "3"}
    return [subprocess.Popen([sys.executable, "-m", "jobqueue.worker"], env=env) for _ in range(n)]

def stop(ws):
    for w in ws:
        w.kill()
        w.wait()

def count(db, where):
    return db.execute(f"SELECT count(*) AS n FROM jobs WHERE {where}").fetchone()["n"]

def load(db, n, seconds):
    db.execute("TRUNCATE jobs")
    for _ in range(n):
        q.submit(db, "sleep", {"seconds": seconds})

def wait(db, n):
    end = time.time() + 120
    while count(db, "status = 'done'") < n and time.time() < end:
        time.sleep(0.05)

with q.connect() as db:
    q.init(db)
    for workers in (1, 4, 16):
        load(db, 2000, 0.01)
        ws = start(workers)
        wait(db, 2000)
        rate = db.execute("SELECT count(*) / extract(epoch FROM max(finished_at) - min(started_at)) AS r "
                          "FROM jobs WHERE status = 'done'").fetchone()["r"]
        stop(ws)
        print(f"workers={workers} jobs/s={rate:.0f}")

    load(db, 1000, 0.05)
    ws = start(8)
    while count(db, "status = 'done'") < 200:
        time.sleep(0.02)
    stop(ws[:4])
    wait(db, 1000)
    print(f"killed 4/8: done={count(db, "status = 'done'")}/1000 "
          f"retried={count(db, 'attempts > 1')}")
    stop(ws[4:])

    db.execute("TRUNCATE jobs")
    ws = start(4)
    time.sleep(2)
    for _ in range(1000):
        q.submit(db, "sleep", {"seconds": 0.01})
        time.sleep(0.01)
    wait(db, 1000)
    p95 = db.execute("SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY "
                     "extract(epoch FROM started_at - created_at) * 1000) AS p FROM jobs").fetchone()["p"]
    stop(ws)
    print(f"p95 submit-to-start at ~100 jobs/s, 4 workers: {p95:.0f} ms")
