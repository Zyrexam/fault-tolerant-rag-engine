from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from app import metrics
from app.api import agent, documents, search
from app.config import settings
from app.db.session import init_db
from app.demo.router import router as demo_router
from app.worker import consumer

_OPEN_PATHS = frozenset({"/healthz"})


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    await init_db()
    yield
    await documents.stop_producer()
    await consumer.stop_producer()


app = FastAPI(title="Fault-Tolerant RAG Engine", lifespan=lifespan)
app.include_router(documents.router)
app.include_router(search.router)
app.include_router(agent.router)
app.include_router(demo_router)


@app.middleware("http")
async def api_key_guard(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    # A browser cannot send X-API-Key when opening a page, so only the static
    # demo HTML is exempt; its data calls and every /v1 route stay protected.
    static_demo = request.method == "GET" and request.url.path == "/demo"
    if (
        settings.api_key
        and not static_demo
        and request.url.path not in _OPEN_PATHS
        and request.headers.get("x-api-key") != settings.api_key
    ):
        return JSONResponse({"detail": "invalid or missing API key"}, status_code=401)
    return await call_next(request)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics_endpoint() -> Response:
    return Response(content=metrics.render(), media_type=metrics.CONTENT_TYPE_LATEST)
