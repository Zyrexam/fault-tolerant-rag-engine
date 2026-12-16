"""Worker fault-tolerance tests against real Postgres, Kafka and MinIO.

Injected failures are monkeypatched exceptions only; the worker, retry loop,
DLQ producer, Postgres upsert and MinIO download are the real code paths.
Kafka/MinIO tests skip when those services are unreachable (e.g. on the host).
"""

import asyncio
import io
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import suppress
from itertools import pairwise
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.structs import TopicPartition
from minio import Minio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.config import settings
from app.db.models import Document, DocumentStatus, IngestionJob
from app.worker import consumer
from app.worker.embedder import embed_documents
from app.worker.parser import chunk_text

DOC_TEXT = "".join(
    f"line {index:03d}: the retry budget guards the ingest pipeline.\n" for index in range(40)
)
EXPECTED_CHUNKS = len(chunk_text(DOC_TEXT))


async def _wait_for(predicate: Callable[[], bool], limit: float) -> None:
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"condition not met within {limit}s")


@pytest.fixture
async def worker_db(
    db: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[async_sessionmaker[Any]]:
    factory = async_sessionmaker(db, expire_on_commit=False)
    monkeypatch.setattr(consumer, "session_factory", factory)
    yield factory


@pytest.fixture
async def kafka_topics(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[str, str]]:
    bootstrap = settings.kafka_bootstrap
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        await asyncio.wait_for(admin.start(), timeout=5)
    except Exception as exc:
        with suppress(Exception):
            await admin.close()
        pytest.skip(f"Kafka not reachable at {bootstrap}: {exc}")

    suffix = uuid.uuid4().hex[:8]
    ingest = f"test.ingest.{suffix}"
    dlq = f"test.dlq.{suffix}"
    await admin.create_topics(
        [
            NewTopic(name=ingest, num_partitions=1, replication_factor=1),
            NewTopic(name=dlq, num_partitions=1, replication_factor=1),
        ]
    )
    monkeypatch.setattr(settings, "kafka_ingest_topic", ingest)
    monkeypatch.setattr(settings, "kafka_dlq_topic", dlq)
    monkeypatch.setattr(settings, "kafka_group_id", f"test-group-{suffix}")
    monkeypatch.setattr(consumer, "_producer", None)
    monkeypatch.setattr(consumer, "_producer_lock", asyncio.Lock())
    try:
        yield ingest, dlq
    finally:
        with suppress(Exception):
            await consumer.stop_producer()
        with suppress(Exception):
            await admin.delete_topics([ingest, dlq])
        await admin.close()


@pytest.fixture
def minio_client() -> Minio:
    client = Minio(
        settings.minio_endpoint,
        access_key=settings.minio_access_key,
        secret_key=settings.minio_secret_key,
        secure=settings.minio_secure,
    )
    try:
        if not client.bucket_exists(settings.minio_bucket):
            client.make_bucket(settings.minio_bucket)
    except Exception as exc:
        pytest.skip(f"MinIO not reachable at {settings.minio_endpoint}: {exc}")
    return client


async def _create_document(
    factory: async_sessionmaker[Any],
    storage: Minio,
    *,
    filename: str = "retry.txt",
    content: str = DOC_TEXT,
) -> tuple[dict[str, str], str]:
    tenant = f"test-{uuid.uuid4().hex[:8]}"
    key = f"{tenant}/{uuid.uuid4().hex}/{filename}"
    data = content.encode()
    storage.put_object(settings.minio_bucket, key, io.BytesIO(data), len(data))
    async with factory() as session:
        document = Document(
            tenant_id=tenant,
            content_sha256=uuid.uuid4().hex + uuid.uuid4().hex,
            filename=filename,
            minio_object_key=key,
        )
        session.add(document)
        await session.flush()
        job = IngestionJob(document_id=document.id)
        session.add(job)
        await session.commit()
        payload = {
            "document_id": str(document.id),
            "job_id": str(job.job_id),
            "tenant_id": tenant,
            "minio_key": key,
        }
    return payload, key


async def _read_topic(topic: str, timeout_s: float = 3.0) -> list[bytes]:
    reader = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap)
    await reader.start()
    partition = TopicPartition(topic, 0)
    reader.assign([partition])
    await reader.seek_to_beginning(partition)
    messages: list[bytes] = []
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline:
            batches = await reader.getmany(timeout_ms=300, max_records=10)
            for records in batches.values():
                messages.extend(r.value for r in records if r.value is not None)
            if messages:
                break
    finally:
        await reader.stop()
    return messages


async def _doc_and_job(
    factory: async_sessionmaker[Any], payload: dict[str, str]
) -> tuple[Document | None, IngestionJob | None, int, int]:
    async with factory() as session:
        document = await session.get(Document, uuid.UUID(payload["document_id"]))
        job = await session.get(IngestionJob, uuid.UUID(payload["job_id"]))
        total, unique = (
            await session.execute(
                text(
                    "SELECT count(*), count(DISTINCT chunk_index) FROM document_chunks"
                    " WHERE document_id = :document_id"
                ),
                {"document_id": uuid.UUID(payload["document_id"])},
            )
        ).one()
    return document, job, int(total), int(unique)


def _deltas(calls: list[float]) -> list[float]:
    return [round(later - earlier, 2) for earlier, later in pairwise(calls)]


def _assert_backoffs(calls: list[float]) -> None:
    deltas = _deltas(calls)
    assert len(deltas) == 3, deltas
    for measured, expected in zip(deltas, (1.0, 2.0, 4.0), strict=True):
        assert expected - 0.1 <= measured <= expected + 1.5, deltas


async def test_transient_error_retries_with_backoff_then_succeeds(
    worker_db: async_sessionmaker[Any],
    kafka_topics: tuple[str, str],
    minio_client: Minio,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, dlq = kafka_topics
    calls: list[float] = []

    def flaky_embed(texts: list[str]) -> list[list[float]]:
        calls.append(time.monotonic())
        if len(calls) < 4:
            raise RuntimeError("injected transient embedding failure")
        return embed_documents(texts)

    monkeypatch.setattr(consumer, "embed_documents", flaky_embed)
    payload, key = await _create_document(worker_db, minio_client)
    try:
        await consumer.process_with_retry(payload)
    finally:
        minio_client.remove_object(settings.minio_bucket, key)

    assert len(calls) == 4
    _assert_backoffs(calls)
    document, job, total, unique = await _doc_and_job(worker_db, payload)
    assert document is not None and document.status == DocumentStatus.COMPLETED
    assert document.chunk_count == EXPECTED_CHUNKS
    assert (total, unique) == (EXPECTED_CHUNKS, EXPECTED_CHUNKS)
    assert job is not None and job.attempt_count == 4
    dlq_messages = await _read_topic(dlq, timeout_s=1.0)
    print(
        f"TRANSIENT PASS calls={len(calls)} deltas={_deltas(calls)} "
        f"chunks={total}/{unique} attempts={job.attempt_count} dlq={len(dlq_messages)}"
    )
    assert dlq_messages == []


async def test_permanent_failure_hits_dlq_after_four_attempts(
    worker_db: async_sessionmaker[Any],
    kafka_topics: tuple[str, str],
    minio_client: Minio,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, dlq = kafka_topics
    calls: list[float] = []

    def always_fail(texts: list[str]) -> list[list[float]]:
        calls.append(time.monotonic())
        raise RuntimeError("injected permanent embedding failure")

    monkeypatch.setattr(consumer, "embed_documents", always_fail)
    payload, key = await _create_document(worker_db, minio_client)
    try:
        await consumer.process_with_retry(payload)
    finally:
        minio_client.remove_object(settings.minio_bucket, key)

    assert len(calls) == 4
    _assert_backoffs(calls)
    document, job, total, _ = await _doc_and_job(worker_db, payload)
    assert document is not None and document.status == DocumentStatus.FAILED_DLQ
    assert total == 0
    assert job is not None and job.attempt_count == 4
    assert job.error_message is not None and "RuntimeError" in job.error_message
    messages = await _read_topic(dlq)
    assert len(messages) == 1
    body = json.loads(messages[0])
    assert body["payload"]["document_id"] == payload["document_id"]
    assert "injected permanent embedding failure" in body["error"]
    print(
        f"PERMANENT PASS calls={len(calls)} deltas={_deltas(calls)} "
        f"status={document.status} attempts={job.attempt_count} dlq={len(messages)}"
    )


async def test_parse_error_goes_straight_to_dlq(
    worker_db: async_sessionmaker[Any],
    kafka_topics: tuple[str, str],
    minio_client: Minio,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, dlq = kafka_topics

    def forbidden(texts: list[str]) -> list[list[float]]:
        raise AssertionError("embedding must not run for an unparseable document")

    monkeypatch.setattr(consumer, "embed_documents", forbidden)
    payload, key = await _create_document(
        worker_db, minio_client, filename="broken.pdf", content="not a pdf at all"
    )
    started = time.monotonic()
    try:
        await consumer.process_with_retry(payload)
    finally:
        elapsed = time.monotonic() - started
        minio_client.remove_object(settings.minio_bucket, key)

    assert elapsed < 2.0, elapsed
    document, job, total, _ = await _doc_and_job(worker_db, payload)
    assert document is not None and document.status == DocumentStatus.FAILED_DLQ
    assert total == 0
    assert job is not None and job.attempt_count == 1
    messages = await _read_topic(dlq)
    assert len(messages) == 1
    assert "ParseError" in json.loads(messages[0])["error"]
    print(
        f"PARSE-ERROR PASS elapsed={elapsed:.2f}s attempts={job.attempt_count} "
        f"dlq={len(messages)}"
    )


async def _produce(topic: str, payload: dict[str, str]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap)
    await producer.start()
    try:
        await producer.send_and_wait(topic, json.dumps(payload).encode())
    finally:
        await producer.stop()


async def test_uncommitted_message_is_redelivered_after_consumer_restart(
    kafka_topics: tuple[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ingest, _ = kafka_topics
    delivered: list[str] = []
    crash = {"enabled": True}

    async def process(payload: dict[str, Any]) -> None:
        delivered.append(payload["document_id"])
        if payload["document_id"] == "crash" and crash["enabled"]:
            raise RuntimeError("injected worker crash before offset commit")

    monkeypatch.setattr(consumer, "process_with_retry", process)

    first = asyncio.create_task(consumer.run())
    try:
        await asyncio.sleep(2.0)
        await _produce(ingest, {"document_id": "warm", "job_id": "warm"})
        await _wait_for(lambda: "warm" in delivered, 20)
        await asyncio.sleep(1.0)  # run() commits the offset right after processing
        await _produce(ingest, {"document_id": "crash", "job_id": "crash"})
        with pytest.raises(RuntimeError, match="injected worker crash"):
            await asyncio.wait_for(first, timeout=30)
    finally:
        if not first.done():
            first.cancel()
            with suppress(asyncio.CancelledError):
                await first

    delivered.clear()
    crash["enabled"] = False
    second = asyncio.create_task(consumer.run())
    try:
        await _wait_for(lambda: "crash" in delivered, 30)
        print(f"OFFSET PASS redelivered after restart={delivered}")
    finally:
        second.cancel()
        with suppress(asyncio.CancelledError):
            await second
