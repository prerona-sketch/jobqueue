from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from . import queue as q
from .worker import HANDLERS

class Job(BaseModel):
    kind: str
    payload: dict = {}
    key: str | None = None
    max_attempts: int = Field(5, ge=1, le=20)

@asynccontextmanager
async def lifespan(app):
    with q.connect() as db:
        q.init(db)
    yield

app = FastAPI(title="Job Queue", lifespan=lifespan)

@app.post("/jobs", status_code=201)
def create(job: Job):
    if job.kind not in HANDLERS:
        raise HTTPException(400, "unknown job kind")
    with q.connect() as db:
        return {"id": q.submit(db, job.kind, job.payload, job.key, job.max_attempts)}

@app.get("/jobs/{job_id}")
def status(job_id: int):
    with q.connect() as db:
        job = q.get(db, job_id)
    if not job:
        raise HTTPException(404, "no such job")
    return job
