import asyncio
import json
import logging
import traceback
import uuid
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from minio import Minio
from sqlalchemy import update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import Document, DocumentChunk, DocumentStatus, IngestionJob
from app.db.session import session_factory
from app.metrics import WORKER
from app.worker.embedder import embed_documents
from app.worker.parser import ParseError, chunk_text, parse_to_text

logger = logging.getLogger(__name__)

RETRY_BACKOFFS = [1, 2, 4]
# asyncpg rejects statements above 32767 bind parameters; 6 columns per row
# means one INSERT can carry at most 5461 chunks. Batches stay in one transaction.
CHUNK_INSERT_BATCH = 500

_producer: AIOKafkaProducer | None = None
_producer_lock = asyncio.Lock()


async def stop_producer() -> None:
    global _producer
    async with _producer_lock:
        if _producer is not None:
            await _producer.stop()
            _producer = None
            logger.warning("PRODUCER_STOPPED")


async def _get_producer() -> AIOKafkaProducer:
    global _producer
    if _producer is None:
        async with _producer_lock:
            if _producer is None:
                producer = AIOKafkaProducer(
                    bootstrap_servers=settings.kafka_bootstrap, acks="all"
                )
                await producer.start()
                _producer = producer
    return _producer


def _get_minio() -> Minio:
    return Minio(
        settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=settings.minio_secure,
    )


def _read_object(minio_key: str) -> bytes:
    reader = _get_minio().get_object(settings.minio_bucket, minio_key)
    try:
        return reader.read()
    finally:
        reader.close()


async def _download(minio_key: str) -> bytes:
    return await asyncio.to_thread(_read_object, minio_key)


async def _insert_chunks(session: AsyncSession, rows: list[dict[str, Any]]) -> None:
    for start in range(0, len(rows), CHUNK_INSERT_BATCH):
        statement = insert(DocumentChunk).values(rows[start : start + CHUNK_INSERT_BATCH])
        statement = statement.on_conflict_do_update(
            constraint="uq_chunks_document_index",
            set_={
                "content": statement.excluded.content,
                "embedding": statement.excluded.embedding,
            },
        )
        await session.execute(statement)


async def process_message(payload: dict[str, Any]) -> None:
    document_id = uuid.UUID(payload["document_id"])

    async with session_factory() as session:
        document = await session.get(Document, document_id)
        if document is None:
            raise ValueError(f"no document {document_id}")
        if document.status == DocumentStatus.COMPLETED:
            return
        await session.execute(
            update(Document)
            .where(Document.id == document_id)
            .values(status=DocumentStatus.PROCESSING)
        )
        job = await session.get(IngestionJob, uuid.UUID(payload["job_id"]))
        if job is not None:
            job.attempt_count += 1
        await session.commit()

    data = await _download(payload["minio_key"])
    text = await asyncio.to_thread(parse_to_text, data, document.filename)
    chunks = await asyncio.to_thread(chunk_text, text)
    vectors = await asyncio.to_thread(embed_documents, chunks)

    rows = [
        {
            "document_id": document_id,
            "tenant_id": document.tenant_id,
            "chunk_index": index,
            "content": chunk,
            "embedding": vector,
        }
        for index, (chunk, vector) in enumerate(zip(chunks, vectors, strict=True))
    ]

    async with session_factory() as session:
        await _insert_chunks(session, rows)

        document = await session.get(Document, document_id)
        if document is not None:
            document.chunk_count = len(rows)
            document.status = DocumentStatus.COMPLETED

        await session.commit()


async def send_to_dlq(payload: dict[str, Any], exc: BaseException) -> None:
    producer = await _get_producer()
    await producer.send_and_wait(
        settings.kafka_dlq_topic,
        value=json.dumps(
            {"payload": payload, "error": "".join(traceback.format_exception(exc))}
        ).encode(),
    )
    async with session_factory() as session:
        job = await session.get(IngestionJob, uuid.UUID(payload["job_id"]))
        if job is not None:
            job.error_message = f"{type(exc).__name__}: {exc}"
        document = await session.get(Document, uuid.UUID(payload["document_id"]))
        if document is not None:
            document.status = DocumentStatus.FAILED_DLQ
        await session.commit()


async def process_with_retry(payload: dict[str, Any]) -> None:
    attempts = len(RETRY_BACKOFFS) + 1
    for attempt in range(attempts):
        try:
            await process_message(payload)
            WORKER.labels("processed").inc()
            return
        except ParseError as exc:
            await send_to_dlq(payload, exc)
            WORKER.labels("dlq").inc()
            return
        except Exception as exc:
            if attempt + 1 >= attempts:
                await send_to_dlq(payload, exc)
                WORKER.labels("dlq").inc()
                return
            await asyncio.sleep(RETRY_BACKOFFS[attempt])


async def run() -> None:
    consumer = AIOKafkaConsumer(
        settings.kafka_ingest_topic,
        bootstrap_servers=settings.kafka_bootstrap,
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
    )
    await consumer.start()
    try:
        while True:
            message = await consumer.getone()
            if message.value is not None:
                payload = json.loads(message.value.decode())
                await process_with_retry(payload)
            await consumer.commit()
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(run())
