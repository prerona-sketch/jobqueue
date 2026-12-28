import os, socket, threading, time, uuid
from . import queue as q

def sleep(payload):
    time.sleep(payload.get("seconds", 0.01))

def boom(payload):
    raise RuntimeError("boom")

HANDLERS = {"sleep": sleep, "boom": boom}

def run_one(db, name, lease=30.0):
    job = q.claim(db, name, lease)
    if not job:
        return False
    stop = threading.Event()

    def beat():
        while not stop.wait(lease / 3):
            with q.connect() as hb:
                q.heartbeat(hb, job, lease)

    t = threading.Thread(target=beat, daemon=True)
    t.start()
    try:
        HANDLERS[job["kind"]](job["payload"])
    except Exception as e:
        q.fail(db, job, repr(e))
    else:
        q.complete(db, job)
    finally:
        stop.set()
        t.join()
    return True

def main():
    name = f"{socket.gethostname()}-{uuid.uuid4().hex[:6]}"
    lease = float(os.getenv("LEASE", "30"))
    with q.connect() as db:
        q.init(db) if os.getenv("INIT") else None
        last = 0.0
        while True:
            if time.monotonic() - last > min(lease / 3, 1):
                q.reap(db)
                last = time.monotonic()
            if not run_one(db, name, lease):
                time.sleep(0.05)

if __name__ == "__main__":
    main()
