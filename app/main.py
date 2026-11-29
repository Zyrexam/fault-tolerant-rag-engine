from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import documents, search
from app.db.session import init_db


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    await init_db()
    yield


app = FastAPI(title="Fault-Tolerant RAG Engine", lifespan=lifespan)
app.include_router(documents.router)
app.include_router(search.router)


@app.get("/healthz")
def healthz() -> dict[str, str]:
    return {"status": "ok"}
