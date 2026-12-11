import asyncio
import os
import uuid

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import Document, DocumentStatus, IngestionJob
from app.db.session import init_db
from app.worker import consumer

DSN = os.environ.get("TEST_POSTGRES_DSN", "postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag")
TENANT = "chaos"
TEXT = "".join(f"line {index:03d}: retry, dedup, checkpoint.\n" for index in range(60))


def fake_embed(texts: list[str]) -> list[list[float]]:
    tail = [0.0] * (settings.embed_dim - 1)
    return [[float(index + 1), *tail] for index, _ in enumerate(texts)]


def crashing_embed(texts: list[str]) -> list[list[float]]:
    raise RuntimeError("worker killed mid-batch")


async def fake_download(minio_key: str) -> bytes:
    return TEXT.encode()


async def chunk_stats(engine: AsyncEngine, document_id: uuid.UUID) -> tuple[int, int]:
    factory = async_sessionmaker(engine, expire_on_commit=False)
    async with factory() as session:
        row = (
            await session.execute(
                text(
                    "SELECT count(*), count(DISTINCT chunk_index) FROM document_chunks"
                    " WHERE document_id = :document_id"
                ),
                {"document_id": document_id},
            )
        ).one()
        return int(row[0]), int(row[1])


async def main() -> None:
    engine = create_async_engine(make_url(DSN))
    await init_db(engine)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    original_factory = consumer.session_factory
    original_download = consumer._download
    original_embed = consumer.embed_documents
    consumer.session_factory = factory
    consumer._download = fake_download

    async with factory() as session:
        document = Document(
            tenant_id=TENANT,
            content_sha256=uuid.uuid4().hex * 2,
            filename="chaos.txt",
            minio_object_key=f"{TENANT}/chaos.txt",
        )
        session.add(document)
        await session.flush()
        job = IngestionJob(document_id=document.id)
        session.add(job)
        await session.commit()
        document_id, job_id = document.id, job.job_id

    payload = {
        "document_id": str(document_id),
        "job_id": str(job_id),
        "tenant_id": TENANT,
        "minio_key": f"{TENANT}/chaos.txt",
    }

    try:
        consumer.embed_documents = crashing_embed
        try:
            await consumer.process_message(payload)
        except RuntimeError as exc:
            print(f"crash simulated: {exc}")
        after_crash = await chunk_stats(engine, document_id)
        print(f"chunks after crash      : total={after_crash[0]} distinct={after_crash[1]}")

        consumer.embed_documents = fake_embed
        await consumer.process_message(payload)
        after_retry = await chunk_stats(engine, document_id)
        print(f"chunks after retry      : total={after_retry[0]} distinct={after_retry[1]}")

        await consumer.process_message(payload)
        after_replay = await chunk_stats(engine, document_id)
        print(f"chunks after replay     : total={after_replay[0]} distinct={after_replay[1]}")

        async with factory() as session:
            stored = await session.get(Document, document_id)
            stored_job = await session.get(IngestionJob, job_id)
            print(f"document status         : {stored.status if stored else None}")
            print(f"attempt_count           : {stored_job.attempt_count if stored_job else None}")

        assert after_crash == (0, 0)
        assert after_retry == after_replay
        assert after_replay[0] == after_replay[1] > 0
    finally:
        consumer.session_factory = original_factory
        consumer._download = original_download
        consumer.embed_documents = original_embed
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
