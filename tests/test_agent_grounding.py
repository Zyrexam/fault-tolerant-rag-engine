import logging
import os
import uuid
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from app.agent.executor import AgentExecutor, PostgresCheckpointStore
from app.agent.llm_client import OLLAMA_BASE_URL, LLMClient
from app.agent.retrieval import make_retriever
from app.agent.steps import check_citations, synthesize_answer
from app.db.models import Document, DocumentChunk, DocumentStatus
from app.db.session import init_db
from app.worker.embedder import embed_documents

BASE_URL = make_url(
    os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")
)
TENANT = "agent-grounding"
MODEL = os.environ.get("AGENT_LLM_MODEL", "qwen2.5:1.5b")

CHUNKS = [
    "Transient failures retry with backoff 1, 2, 4 seconds before the job is sent "
    "to the dead letter queue.",
    "Documents are ingested through Kafka and stored in Postgres with pgvector.",
]

ECHO_CONTEXT = "The refund window for monthly charges is 14 days from the invoice date."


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


async def _seed(engine: AsyncEngine) -> None:
    vectors = embed_documents(CHUNKS)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        document = Document(
            tenant_id=TENANT,
            content_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
            filename="grounding.txt",
            minio_object_key=f"{TENANT}/grounding.txt",
            status=DocumentStatus.COMPLETED,
            chunk_count=len(CHUNKS),
        )
        session.add(document)
        await session.flush()
        session.add_all(
            DocumentChunk(
                document_id=document.id,
                tenant_id=TENANT,
                chunk_index=index,
                content=content,
                embedding=vector,
            )
            for index, (content, vector) in enumerate(zip(CHUNKS, vectors, strict=True))
        )
        await session.commit()


@pytest.mark.requires_ollama
async def test_agent_gate_blocks_off_corpus(
    db: AsyncEngine, caplog: pytest.LogCaptureFixture
) -> None:
    await _seed(db)
    factory = async_sessionmaker(db, expire_on_commit=False)
    llm = LLMClient(OLLAMA_BASE_URL, MODEL)
    executor = AgentExecutor(
        PostgresCheckpointStore(factory),
        llm,
        make_retriever(factory),
    )
    try:
        with caplog.at_level(logging.INFO):
            outcome = await executor.start(TENANT, "What is the CEO's favorite color?")
    finally:
        await llm.close()

    assert outcome.answer == "Not found in docs"
    assert outcome.total_llm_calls == 1
    assert sum("LLM_REQUEST" in record.message for record in caplog.records) == 1
    assert "AGENT_GATE_TRIGGERED" in caplog.text


@pytest.mark.requires_ollama
async def test_echo_rejected(caplog: pytest.LogCaptureFixture) -> None:
    llm = LLMClient(OLLAMA_BASE_URL, MODEL)
    contexts = [CHUNKS[0], ECHO_CONTEXT]
    try:
        with caplog.at_level(logging.INFO):
            result = await synthesize_answer(
                llm, "What is the refund window for monthly charges?", contexts, "OK"
            )
    finally:
        await llm.close()

    assert result.found is False
    assert result.confidence == 0.0
    assert result.citations == ()
    assert "ECHO_DETECTED" in caplog.text


def test_refusal_is_not_found(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO):
        result = check_citations("I do not know.", CHUNKS)

    assert result.found is False
    assert result.confidence == 0.0
    assert result.citations == ()
    assert "CITATION_REFUSAL" in caplog.text
