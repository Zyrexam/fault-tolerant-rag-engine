import os
import threading
import uuid
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.api.documents import _find_by_sha
from app.config import settings
from app.db.models import Document, DocumentStatus, IngestionJob
from app.db.session import init_db
from app.worker import consumer
from app.worker.parser import chunk_text

BASE_URL = make_url(
    os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")
)

DOC_TEXT = "".join(
    f"line {i:03d}: the retry budget guards the ingest pipeline.\n" for i in range(20)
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


@pytest.fixture
async def session(db: AsyncEngine) -> AsyncIterator[AsyncSession]:
    async with async_sessionmaker(db, expire_on_commit=False)() as opened:
        yield opened


def make_document(**overrides: object) -> Document:
    values = {
        "tenant_id": "acme",
        "content_sha256": "a" * 64,
        "filename": "guide.md",
        "minio_object_key": "acme/guide.md",
    }
    return Document(**{**values, **overrides})


async def _snapshot(engine: AsyncEngine, document_id: uuid.UUID) -> list[tuple[int, str, str]]:
    async with async_sessionmaker(engine, expire_on_commit=False)() as session:
        rows = await session.execute(
            text(
                "SELECT chunk_index, content, embedding::text FROM document_chunks"
                " WHERE document_id = :document_id ORDER BY chunk_index"
            ),
            {"document_id": document_id},
        )
        return [tuple(row) for row in rows]


async def test_worker_replay_does_not_duplicate_chunks(
    db: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = DOC_TEXT.encode()
    expected = len(chunk_text(DOC_TEXT))
    assert expected > 1

    async def fake_download(minio_key: str) -> bytes:
        return data

    embed_threads: list[threading.Thread] = []

    def fake_embed(texts: list[str]) -> list[list[float]]:
        embed_threads.append(threading.current_thread())
        zero_tail = [0.0] * (settings.embed_dim - 1)
        return [[float(index + 1), *zero_tail] for index, _ in enumerate(texts)]

    monkeypatch.setattr(consumer, "_download", fake_download)
    monkeypatch.setattr(consumer, "embed_documents", fake_embed)
    monkeypatch.setattr(
        consumer, "session_factory", async_sessionmaker(db, expire_on_commit=False)
    )

    async with async_sessionmaker(db, expire_on_commit=False)() as session:
        document = make_document()
        session.add(document)
        await session.flush()
        job = IngestionJob(document_id=document.id)
        session.add(job)
        await session.commit()
        document_id, job_id = document.id, job.job_id

    payload = {
        "document_id": str(document_id),
        "job_id": str(job_id),
        "tenant_id": "acme",
        "minio_key": "acme/guide.md",
    }

    snapshots: list[list[tuple[int, str, str]]] = []
    for _ in range(2):
        await consumer.process_message(payload)

        async with async_sessionmaker(db, expire_on_commit=False)() as session:
            stored = await session.get(Document, document_id)
            assert stored is not None
            total, unique = (
                await session.execute(
                    text(
                        "SELECT count(*), count(DISTINCT (document_id, chunk_index))"
                        " FROM document_chunks WHERE document_id = :document_id"
                    ),
                    {"document_id": document_id},
                )
            ).one()
            assert stored.status == DocumentStatus.COMPLETED
            assert stored.chunk_count == expected
            assert total == expected
            assert unique == expected

        snapshots.append(await _snapshot(db, document_id))

    assert snapshots[0] == snapshots[1]
    assert len(snapshots[0]) == expected
    assert embed_threads and all(
        thread is not threading.main_thread() for thread in embed_threads
    )


async def test_upload_dedup_finds_existing_document(session: AsyncSession) -> None:
    document = make_document()
    session.add(document)
    await session.commit()

    found = await _find_by_sha(session, "acme", document.content_sha256)
    assert found is not None
    assert found.id == document.id

    assert await _find_by_sha(session, "acme", "b" * 64) is None
    assert await _find_by_sha(session, "other", document.content_sha256) is None


async def test_replay_of_a_completed_document_is_a_noop(
    db: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    factory = async_sessionmaker(db, expire_on_commit=False)
    async with factory() as session:
        document = make_document(status=DocumentStatus.COMPLETED)
        session.add(document)
        await session.flush()
        job = IngestionJob(document_id=document.id)
        session.add(job)
        await session.commit()
        payload = {
            "document_id": str(document.id),
            "job_id": str(job.job_id),
            "tenant_id": "acme",
            "minio_key": "acme/guide.md",
        }

    async def forbidden(*args: object) -> object:
        raise AssertionError("a completed document must not be processed again")

    monkeypatch.setattr(consumer, "_download", forbidden)
    monkeypatch.setattr(consumer, "embed_documents", forbidden)
    monkeypatch.setattr(consumer, "session_factory", factory)

    await consumer.process_message(payload)

    async with factory() as session:
        stored = await session.get(Document, document.id)
        assert stored is not None
        assert stored.status == DocumentStatus.COMPLETED


async def test_attempt_count_increments_on_failure_and_success(
    db: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = DOC_TEXT.encode()

    async def fake_download(minio_key: str) -> bytes:
        return data

    calls = {"n": 0}

    def flaky_embed(texts: list[str]) -> list[list[float]]:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient")
        zero_tail = [0.0] * (settings.embed_dim - 1)
        return [[1.0, *zero_tail] for _ in texts]

    monkeypatch.setattr(consumer, "_download", fake_download)
    monkeypatch.setattr(consumer, "embed_documents", flaky_embed)
    monkeypatch.setattr(
        consumer, "session_factory", async_sessionmaker(db, expire_on_commit=False)
    )

    async with async_sessionmaker(db, expire_on_commit=False)() as session:
        document = make_document()
        session.add(document)
        await session.flush()
        job = IngestionJob(document_id=document.id)
        session.add(job)
        await session.commit()
        payload = {
            "document_id": str(document.id),
            "job_id": str(job.job_id),
            "tenant_id": "acme",
            "minio_key": "acme/guide.md",
        }

    with pytest.raises(RuntimeError, match="transient"):
        await consumer.process_message(payload)

    async with async_sessionmaker(db, expire_on_commit=False)() as session:
        stored = await session.get(IngestionJob, uuid.UUID(payload["job_id"]))
        assert stored is not None
        assert stored.attempt_count == 1

    await consumer.process_message(payload)

    async with async_sessionmaker(db, expire_on_commit=False)() as session:
        stored = await session.get(IngestionJob, uuid.UUID(payload["job_id"]))
        assert stored is not None
        assert stored.attempt_count == 2
