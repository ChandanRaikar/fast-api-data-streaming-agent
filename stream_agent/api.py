"""Scoped API, bounded SSE and internal observability."""
import asyncio
import json
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, StreamingResponse, FileResponse
from redis.asyncio import Redis as AsyncRedis
from redis.exceptions import RedisError
from starlette.concurrency import run_in_threadpool
from stream_agent.config import settings
from stream_agent.kafka import Publisher
from stream_agent.models import Event
from stream_agent.store import Store, redis_options
from stream_agent.monitor import Monitor
from stream_agent.security import BoundedBody, key_allowed

monitor = Monitor()
static = Path(__file__).parent


def dependency_health(app):
    try:
        app.state.store.client.ping()
        # Avoid blocking behind a busy write, fail readiness instead.
        if not app.state.publisher.lock.acquire(timeout=1):
            return False
        try:
            topics = app.state.publisher.producer.list_topics(timeout=3).topics
        finally:
            app.state.publisher.lock.release()
        required = (settings.input_topic, settings.result_topic, settings.alert_topic, settings.insight_topic, settings.dlq_topic)
        return all(t in topics and not topics[t].error for t in required)
    except Exception:
        return False


@asynccontextmanager
async def lifespan(app):
    if settings.production and settings.role != "api":
        raise ValueError("APP_ROLE must be api")
    app.state.store = Store(settings)
    app.state.publisher = Publisher(settings)
    app.state.sse_slots = asyncio.Semaphore(settings.max_sse)
    app.state.async_redis = AsyncRedis.from_url(settings.redis_url, **redis_options(settings, True))
    server = monitor.serve(settings.metrics_port)

    async def check():
        while True:
            monitor.tick()
            monitor.ready(await run_in_threadpool(dependency_health, app))
            await asyncio.sleep(5)

    task = asyncio.create_task(check())
    try:
        yield
    finally:
        monitor.ready(False)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await app.state.async_redis.aclose()
        app.state.store.client.close()
        server.shutdown()


app = FastAPI(title="Stream Agent", version="1.0.0", lifespan=lifespan, docs_url=None if settings.production else "/docs",
              redoc_url=None, openapi_url=None if settings.production else "/openapi.json")
app.add_middleware(BoundedBody, max_bytes=settings.max_input_bytes)


async def scoped(request, key, scope):
    if not key_allowed(settings, scope, key):
        monitor.inc("auth_failures_total")
        raise HTTPException(401, "Invalid or missing API key")
    limit = settings.ingest_rpm if scope == "ingest" else settings.read_rpm
    try:
        allowed, retry = await run_in_threadpool(request.app.state.store.allow_request, scope, limit)
    except RedisError:
        raise HTTPException(503, "Rate limiter unavailable")
    if not allowed:
        monitor.inc("rate_limited_total")
        raise HTTPException(429, "Rate limit exceeded", headers={"Retry-After": str(retry)})


async def authorize(request: Request, x_api_key: str = Header(default="")):
    await scoped(request, x_api_key, "read")


async def ingest(request: Request, x_api_key: str = Header(default="")):
    await scoped(request, x_api_key, "ingest")


@app.middleware("http")
async def common_headers(request, call_next):
    start = time.monotonic()
    try:
        response = await call_next(request)
    except Exception:
        monitor.inc("http_errors_total")
        raise
    monitor.inc("http_requests_total")
    monitor.inc(f"http_{response.status_code // 100}xx_total")
    monitor.observe("http_response_duration_seconds", time.monotonic() - start)
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Cache-Control"] = "no-store"
    # Swagger uses inline assets; only enabled in development.
    if request.url.path not in {"/docs", "/openapi.json"}:
        response.headers["Content-Security-Policy"] = "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
    return response


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def dashboard():
    content = (static / "dashboard.html").read_text(encoding="utf-8")
    if settings.production:
        content = content.replace('<a href="/docs">API reference</a>', "")
    return content


@app.get("/assets/dashboard.js", include_in_schema=False)
def js():
    return FileResponse(static / "dashboard.js", media_type="application/javascript")


@app.get("/assets/dashboard.css", include_in_schema=False)
def css():
    return FileResponse(static / "dashboard.css", media_type="text/css")


@app.get("/health", dependencies=[Depends(authorize)])
def health(request: Request):
    if not dependency_health(request.app):
        raise HTTPException(503, "Kafka or Redis unavailable")
    return {"status": "ok", "redis": "ok", "kafka": "ok"}


@app.post("/api/events", status_code=202, dependencies=[Depends(ingest)])
def publish(event: Event, request: Request):
    if settings.production and not {"event_id", "timestamp"}.issubset(event.model_fields_set):
        raise HTTPException(422, "Explicit event_id and timestamp required for production ingestion")
    payload = event.model_dump_json()
    if len(payload.encode()) > settings.max_input_bytes:
        raise HTTPException(413, "Serialized event exceeds maximum size")
    try:
        request.app.state.publisher.send(settings.input_topic, event.partition_key, payload)
    except Exception:
        monitor.inc("kafka_ingest_errors_total")
        raise HTTPException(503, {"message": "Delivery not confirmed; retry same event", "event": event.model_dump(mode="json")})
    monitor.inc("ingest_accepted_total")
    return {"accepted": True, "event": event}


@app.get("/api/stats", dependencies=[Depends(authorize)])
def stats(request: Request):
    return request.app.state.store.counts()


@app.get("/api/activity", dependencies=[Depends(authorize)])
def activity(request: Request, limit: int = Query(50, ge=1, le=200)):
    return request.app.state.store.latest(limit)


@app.get("/api/stream", dependencies=[Depends(authorize)])
async def stream(request: Request, last_event_id: str | None = Header(default=None),
                 cursor: str | None = Query(default=None)):
    start = last_event_id or cursor or "$"
    if start != "$" and not re.fullmatch(r"\d{1,20}-\d{1,20}", start):
        raise HTTPException(400, "Invalid Redis stream cursor")
    slots = request.app.state.sse_slots
    if slots.locked():
        raise HTTPException(503, "SSE connection capacity reached", headers={"Retry-After": "5"})
    await slots.acquire()

    async def generate():
        client = request.app.state.async_redis
        stream_key = f"{settings.prefix}:activity"
        try:
            current = start
            if current == "$":
                latest = await client.xrevrange(stream_key, count=1)
                current = latest[0][0] if latest else "0-0"
            yield ": connected\n\n"
            # Bound connection duration to regularly recheck credentials.
            deadline = time.monotonic() + 3600
            while time.monotonic() < deadline and not await request.is_disconnected():
                messages = await client.xread({stream_key: current}, count=100, block=5000)
                if not messages:
                    yield ": heartbeat\n\n"
                    continue
                for _, records in messages:
                    for event_id, fields in records:
                        current = event_id
                        body = json.dumps({"type": fields["type"], "data": json.loads(fields["data"])})
                        yield f"id: {event_id}\nevent: activity\ndata: {body}\n\n"
        finally:
            slots.release()

    return StreamingResponse(generate(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
