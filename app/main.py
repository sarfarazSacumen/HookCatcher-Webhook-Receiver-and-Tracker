import json
import logging
from contextlib import asynccontextmanager
from typing import Literal, Optional

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool

from .config import Settings
from .db import Database
from .handlers import default_handler
from .providers import PROVIDERS
from .ratelimit import RateLimiter
from .worker import Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

Status = Literal["RECEIVED", "PROCESSING", "DONE", "FAILED", "DEAD"]


def create_app(settings: Optional[Settings] = None, handler=default_handler,
               start_worker: bool = True) -> FastAPI:
    settings = settings or Settings.from_env()
    db = Database(settings.db_path)
    worker = Worker(db, settings, handler)
    limiter = RateLimiter(settings.rate_limit_per_minute)

    @asynccontextmanager
    async def lifespan(app):
        if start_worker:
            worker.start()
        yield
        worker.stop()

    app = FastAPI(title="HookCatcher", lifespan=lifespan)
    app.state.db, app.state.worker = db, worker

    @app.post("/webhooks/{provider}", status_code=202)
    async def receive(provider: str, request: Request):
        adapter = PROVIDERS.get(provider)
        if adapter is None:
            raise HTTPException(404, "unknown provider")
        source = f"{provider}:{request.client.host if request.client else 'unknown'}"
        if not limiter.allow(source):
            raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": "60"})
        secret = getattr(settings, adapter.secret_attr)
        if not secret:  # fail closed
            raise HTTPException(503, "provider not configured")

        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > settings.max_body_bytes:
                raise HTTPException(413, "payload too large")
        raw = bytes(body)

        # Verify the exact bytes received, BEFORE any JSON parsing.
        if not adapter.verify(raw, request.headers, secret):
            raise HTTPException(401, "invalid signature")

        delivery_id = adapter.delivery_id(request.headers)
        if not delivery_id:
            raise HTTPException(400, "missing delivery id")
        try:
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise ValueError
            repository = adapter.repository(payload)
        except (ValueError, AttributeError):
            raise HTTPException(400, "body must be a valid webhook JSON object")

        event_id, created = await run_in_threadpool(
            db.insert_event, provider, delivery_id,
            adapter.event_type(request.headers), repository, raw)
        if created:
            worker.notify()
        return {"id": event_id, "duplicate": not created}

    @app.get("/events")
    def list_events(status: Optional[Status] = None, provider: Optional[str] = None,
                    repository: Optional[str] = None, event_type: Optional[str] = None,
                    limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)):
        return db.list_events(status, provider, repository, event_type, limit, offset)

    @app.get("/events/{event_id}")
    def get_event(event_id: int):
        event = db.get_event(event_id)
        if event is None:
            raise HTTPException(404, "event not found")
        return event

    @app.post("/events/{event_id}/replay", status_code=202)
    def replay(event_id: int):
        if db.get_event(event_id) is None:
            raise HTTPException(404, "event not found")
        if not db.replay(event_id):
            raise HTTPException(409, "only DEAD events can be replayed")
        worker.notify()
        return {"id": event_id, "status": "RECEIVED"}

    @app.get("/metrics")
    def metrics():
        return db.metrics()

    return app
