import asyncio
from collections.abc import AsyncIterable
from uuid import uuid4

from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Request
from fastapi.sse import EventSourceResponse, ServerSentEvent
from fastapi.templating import Jinja2Templates
from sqlalchemy.orm import Session
from starlette.concurrency import run_in_threadpool

import crud
import models
import schemas
import utility
from database import SessionLocal, engine
from pubsub import hub

models.Base.metadata.create_all(bind=engine)

app = FastAPI()
templates = Jinja2Templates(directory="templates")

QUEUE_WAIT_TIMEOUT_S = 15.0


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def serialize_analysis(job: models.SentimentAnalysis | None) -> dict | None:
    if not job:
        return None
    return {
        "request_id": job.request_id,
        "status": job.status,
        "readability": job.readability,
        "sentiment": job.sentiment,
        "error": job.error
    }


def snapshot_generate(request_id: str) -> dict | None:
    db = SessionLocal()
    try:
        job = crud.req_id_content(db, request_id)
        if not job:
            return None
        cached_analysis = crud.fetch_old_analysis(db, job.search_term_id)
        return {
            "request_id": job.request_id,
            "status": job.status,
            "topic": job.search_term.term if job.search_term else None,
            "generated_text": job.content or "",
            "error": job.error,
            "analysis": serialize_analysis(cached_analysis)
        }
    finally:
        db.close()


def snapshot_analysis(request_id: str) -> dict | None:
    db = SessionLocal()
    try:
        job = crud.req_id_analysis(db, request_id)
        if not job:
            return None
        return serialize_analysis(job)
    finally:
        db.close()


@app.get("/")
def read_root(request: Request):
    return templates.TemplateResponse(request, "index2.html")

@app.post("/generate/", status_code=202, response_model=schemas.JobAcceptedResponse)
def generate_content(
    payload: schemas.GeneratePayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    search_term = crud.if_search_term(db, payload.topic)

    existing = crud.reusable_content(db, search_term.id)
    if existing:
        return {"request_id": existing.request_id, "status": existing.status}

    request_id = str(uuid4())
    crud.create_job(db, request_id, search_term.id)
    background_tasks.add_task(utility.content_generation, request_id, payload.topic)
    return {"request_id": request_id, "status": "pending"}


@app.get("/generate/{request_id}", response_model=schemas.GenerateStatusResponse)
def get_generate_status(request_id: str, db: Session = Depends(get_db)):
    job = crud.req_id_content(db, request_id)
    if not job:
        raise HTTPException(status_code=404, detail="Generation request not found")
    cached_analysis = crud.fetch_old_analysis(db, job.search_term_id)
    return {
        "request_id": job.request_id,
        "status": job.status,
        "topic": job.search_term.term if job.search_term else None,
        "generated_text": job.content or "",
        "error": job.error,
        "analysis": serialize_analysis(cached_analysis)
    }


@app.get("/generate/{request_id}/stream", response_class=EventSourceResponse)
async def stream_generate_status(request_id: str, request: Request) -> AsyncIterable[ServerSentEvent]:
    sub = hub.subscribe(request_id)
    q, queue = sub
    try:
        snap = await run_in_threadpool(snapshot_generate, request_id)
        if not snap:
            raise HTTPException(status_code=404, detail="Generation request not found")

        yield ServerSentEvent(
            event="status",
            data={"request_id": request_id, "status": snap["status"], "topic": snap["topic"]}
        )

        sent_length = len(snap["generated_text"])
        if sent_length > 0:
            yield ServerSentEvent(
                event="delta",
                data={
                    "request_id": request_id,
                    "delta": snap["generated_text"],
                    "generated_text": snap["generated_text"]
                }
            )

        if snap["status"] == "completed":
            yield ServerSentEvent(event="complete", data=snap)
            return
        if snap["status"] == "failed":
            yield ServerSentEvent(event="error", data=snap)
            return

        while True:
            if await request.is_disconnected():
                break

            try:
                msg = await asyncio.wait_for(queue.get(), timeout=QUEUE_WAIT_TIMEOUT_S)
            except TimeoutError:
                continue

            event_name = msg["event"]
            data = msg["data"]

            if event_name == "delta":
                text = data["generated_text"]
                if len(text) <= sent_length:
                    continue
                sent_length = len(text)

            yield ServerSentEvent(event=event_name, data=data)

            if event_name in ("complete", "error"):
                break
    finally:
        hub.unsubscribe(request_id, sub)

@app.post("/analyse/", status_code=202, response_model=schemas.JobAcceptedResponse)
def analyse_content(
    payload: schemas.AnalysePayload,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db)
):
    term_key = payload.topic.strip() if payload.topic and payload.topic.strip() else payload.content.strip()[:200]
    search_term = crud.if_search_term(db, term_key)

    existing = crud.fetch_old_analysis(db, search_term.id)
    if existing and (existing.input_content or "").strip() == payload.content.strip():
        return {"request_id": existing.request_id, "status": existing.status}

    request_id = str(uuid4())
    crud.create_sentiment(db, request_id, search_term.id, payload.content)
    background_tasks.add_task(utility.content_analysis, request_id, payload.content)
    return {"request_id": request_id, "status": "pending"}


@app.get("/analyse/{request_id}", response_model=schemas.AnalyseStatusResponse)
def get_analyse_status(request_id: str, db: Session = Depends(get_db)):
    job = crud.req_id_analysis(db, request_id)
    if not job:
        raise HTTPException(status_code=404, detail="Analysis request not found")
    return serialize_analysis(job)


@app.get("/analyse/{request_id}/stream", response_class=EventSourceResponse)
async def stream_analyse_status(request_id: str, request: Request) -> AsyncIterable[ServerSentEvent]:
    sub = hub.subscribe(request_id)
    q, queue = sub
    try:
        snap = await run_in_threadpool(snapshot_analysis, request_id)
        if not snap:
            raise HTTPException(status_code=404, detail="Analysis request not found")

        if snap["status"] == "completed":
            yield ServerSentEvent(event="complete", data=snap)
            return
        if snap["status"] == "failed":
            yield ServerSentEvent(event="error", data=snap)
            return

        yield ServerSentEvent(event="progress", data=snap)

        while True:
            if await request.is_disconnected():
                break

            try:
                msg = await asyncio.wait_for(queue.get(), timeout=QUEUE_WAIT_TIMEOUT_S)
            except TimeoutError:
                continue

            event_name = msg["event"]
            yield ServerSentEvent(event=event_name, data=msg["data"])

            if event_name in ("complete", "error"):
                break
    finally:
        hub.unsubscribe(request_id, sub)
