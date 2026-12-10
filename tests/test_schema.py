import os
import uuid
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import settings
from app.db.models import Document, DocumentChunk
from app.db.session import init_db

BASE_URL = make_url(
    os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")
)
EMBEDDING = [0.0] * settings.embed_dim
SHA = "a" * 64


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


@pytest.fixture
async def session(db: AsyncEngine) -> AsyncIterator[AsyncSession]:
    async with async_sessionmaker(db, expire_on_commit=False)() as opened:
        yield opened


def make_document(**overrides: object) -> Document:
    values = {
        "tenant_id": "acme",
        "content_sha256": SHA,
        "filename": "guide.md",
        "minio_object_key": "raw/acme/guide.md",
    }
    return Document(**{**values, **overrides})


async def test_creates_all_tables_and_both_index_kinds(db: AsyncEngine) -> None:
    async with db.connect() as conn:
        tables = set(
            (
                await conn.execute(
                    text("SELECT tablename FROM pg_tables WHERE schemaname = current_schema()")
                )
            ).scalars()
        )
        indexes: dict[str, str] = dict(
            (
                await conn.execute(
                    text(
                        "SELECT indexname, indexdef FROM pg_indexes"
                        " WHERE schemaname = current_schema()"
                    )
                )
            ).all()
        )

    assert {"documents", "ingestion_jobs", "document_chunks", "agent_runs", "agent_steps"} <= tables
    assert "hnsw" in indexes["ix_chunks_embedding_hnsw"]
    assert "vector_cosine_ops" in indexes["ix_chunks_embedding_hnsw"]
    assert "gin" in indexes["ix_chunks_search_tsv_gin"]


async def test_search_tsv_is_generated_and_rankable(session: AsyncSession) -> None:
    doc = make_document()
    session.add(doc)
    await session.flush()
    session.add(
        DocumentChunk(
            document_id=doc.id,
            tenant_id="acme",
            chunk_index=0,
            content="Kafka routes poison messages to the DLQ after ERR_504",
            embedding=EMBEDDING,
        )
    )
    await session.commit()

    column_type, rank = (
        await session.execute(
            text(
                "SELECT pg_typeof(search_tsv)::text,"
                " ts_rank_cd(search_tsv, plainto_tsquery('english', 'kafka'))"
                " FROM document_chunks"
            )
        )
    ).one()

    assert column_type == "tsvector"
    assert rank > 0


async def test_chunk_index_is_unique_per_document(session: AsyncSession) -> None:
    doc = make_document()
    session.add(doc)
    await session.flush()

    for _ in range(2):
        session.add(
            DocumentChunk(
                document_id=doc.id,
                tenant_id="acme",
                chunk_index=0,
                content="same position",
                embedding=EMBEDDING,
            )
        )

    with pytest.raises(IntegrityError):
        await session.commit()


async def test_tenant_sha_pair_is_unique(session: AsyncSession) -> None:
    session.add(make_document())
    await session.flush()
    session.add(make_document(tenant_id="acme"))

    with pytest.raises(IntegrityError):
        await session.commit()


async def test_deleting_document_removes_chunks(session: AsyncSession) -> None:
    doc = make_document()
    session.add(doc)
    await session.flush()
    session.add(
        DocumentChunk(
            document_id=doc.id,
            tenant_id="acme",
            chunk_index=0,
            content="cascades",
            embedding=EMBEDDING,
        )
    )
    await session.commit()

    await session.delete(doc)
    await session.commit()

    remaining = (await session.execute(text("SELECT count(*) FROM document_chunks"))).scalar_one()
    assert remaining == 0
