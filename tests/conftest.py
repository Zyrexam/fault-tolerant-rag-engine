import os
import uuid
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from app.db.session import init_db

BASE_URL = make_url(
    os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")
)


@pytest.fixture
async def db() -> AsyncIterator[AsyncEngine]:
    name = f"test_{uuid.uuid4().hex[:8]}"
    admin = create_async_engine(BASE_URL.set(database="postgres"), isolation_level="AUTOCOMMIT")
    try:
        async with admin.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{name}"'))
    except (OSError, OperationalError) as exc:
        await admin.dispose()
        pytest.skip(f"Postgres not reachable at {BASE_URL.render_as_string()}: {exc}")

    engine = create_async_engine(BASE_URL.set(database=name))
    await init_db(engine)
    try:
        yield engine
    finally:
        await engine.dispose()
        async with admin.connect() as conn:
            await conn.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        await admin.dispose()
