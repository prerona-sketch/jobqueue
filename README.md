# Job Queue
PostgreSQL-backed queue: SKIP LOCKED claiming, heartbeats and leases, exponential backoff,
dead-letter state, idempotency keys. Delivery is at least once, so handlers must be safe to repeat.

    docker compose up -d
    pip install -r requirements.txt
    uvicorn jobqueue.api:app
    python -m jobqueue.worker      # run as many as you like
    python -m pytest               # empties the jobs table
    python bench.py                # empties the jobs table
