# Job Queue
PostgreSQL-backed queue: SKIP LOCKED claiming, heartbeats and leases, exponential backoff,
dead-letter state, idempotency keys. Delivery is at least once, so handlers must be safe to repeat.

    docker compose up -d
    pip install -r requirements.txt
    uvicorn jobqueue.api:app
    python -m jobqueue.worker      # run as many as you like
    python -m pytest               # empties the jobs table
    python bench.py                # empties the jobs table

## Benchmark results
Machine: AMD Ryzen 7 5700U with Radeon Graphics         , 15 GB RAM, Windows, PostgreSQL 17

| Test | Result |
|---|---|
| Throughput, 1 worker (10 ms jobs) | 64 jobs/s |
| Throughput, 4 workers | 245 jobs/s |
| Throughput, 16 workers | 904 jobs/s |
| 4 of 8 workers killed mid-run | 1000/1000 completed, 4 retried |
| p95 submit-to-start, about 100 jobs/s, 4 workers | 13 ms |
