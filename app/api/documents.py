import asyncio
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

from aiokafka import AIOKafkaProducer
from fastapi import APIRouter, File, Form, HTTPException, Response, UploadFile
from minio import Minio
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import Document, DocumentStatus, IngestionJob
from app.db.session import session_factory
from app.metrics import UPLOADS

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1")

ALLOWED_EXTENSIONS = {".pdf", ".md", ".txt"}
_CHUNK_BYTES = 1 << 20
MAX_UPLOAD_BYTES = 10 * 1024 * 1024

_minio: Minio | None = None
_producer: AIOKafkaProducer | None = None
_producer_lock = asyncio.Lock()


class UploadResponse(BaseModel):
    job_id: str
    document_id: str
    status: str = "QUEUED"


class DeduplicatedResponse(BaseModel):
    status: Literal["DEDUPLICATED"]
    embeddings_skipped: bool


class JobStatusResponse(BaseModel):
    job_id: str
    document_id: str
    status: DocumentStatus
    attempt_count: int
    error_message: str | None
    chunk_count: int


def _extension(filename: str | None) -> str:
    return Path(filename or "").suffix.lower()


def _get_minio() -> Minio:
    global _minio
    if _minio is None:
        _minio = Minio(
            settings.minio_endpoint,
            access_key=settings.minio_access_key,
            secret_key=settings.minio_secret_key,
            secure=settings.minio_secure,
        )
    return _minio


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


async def stop_producer() -> None:
    global _producer
    async with _producer_lock:
        if _producer is not None:
            await _producer.stop()
            _producer = None
            logger.warning("PRODUCER_STOPPED")


async def _hash_file(upload: UploadFile) -> str:
    if upload.size is not None and upload.size > MAX_UPLOAD_BYTES:
        raise HTTPException(413, "file exceeds the 10 MB limit")
    digest = hashlib.sha256()
    total = 0
    while chunk := await upload.read(_CHUNK_BYTES):
        total += len(chunk)
        if total > MAX_UPLOAD_BYTES:
            raise HTTPException(413, "file exceeds the 10 MB limit")
        digest.update(chunk)
    return digest.hexdigest()


async def _find_by_sha(session: AsyncSession, tenant_id: str, sha: str) -> Document | None:
    result = await session.execute(
        select(Document).where(
            Document.tenant_id == tenant_id,
            Document.content_sha256 == sha,
        )
    )
    return result.scalars().first()


def _upload_to_minio(upload: UploadFile, key: str) -> None:
    client = _get_minio()
    if not client.bucket_exists(settings.minio_bucket):
        client.make_bucket(settings.minio_bucket)
    upload.file.seek(0, os.SEEK_END)
    length = upload.file.tell()
    upload.file.seek(0)
    client.put_object(settings.minio_bucket, key, upload.file, length)


async def _publish(payload: dict[str, str]) -> None:
    producer = await _get_producer()
    await producer.send_and_wait(settings.kafka_ingest_topic, value=json.dumps(payload).encode())


def _duplicate_response() -> DeduplicatedResponse:
    return DeduplicatedResponse(status="DEDUPLICATED", embeddings_skipped=True)


async def _latest_job(session: AsyncSession, document_id: UUID) -> IngestionJob | None:
    result = await session.execute(
        select(IngestionJob)
        .where(IngestionJob.document_id == document_id)
        .order_by(IngestionJob.updated_at.desc())
        .limit(1)
    )
    return result.scalars().first()


async def _handle_existing(
    response: Response, session: AsyncSession, existing: Document
) -> UploadResponse | DeduplicatedResponse:
    if existing.status == DocumentStatus.COMPLETED:
        UPLOADS.labels("deduplicated").inc()
        response.status_code = 200
        return _duplicate_response()

    if existing.status == DocumentStatus.FAILED_DLQ:
        existing.status = DocumentStatus.PENDING
        retry_job = IngestionJob(document_id=existing.id)
        session.add(retry_job)
        await session.flush()
        await _publish(
            {
                "job_id": str(retry_job.job_id),
                "document_id": str(existing.id),
                "tenant_id": existing.tenant_id,
                "minio_key": existing.minio_object_key,
            }
        )
        await session.commit()
        UPLOADS.labels("retried").inc()
        return UploadResponse(
            job_id=str(retry_job.job_id), document_id=str(existing.id), status="RETRYING"
        )

    job = await _latest_job(session, existing.id)
    UPLOADS.labels("in_progress").inc()
    return UploadResponse(
        job_id=str(job.job_id) if job is not None else "",
        document_id=str(existing.id),
        status=existing.status.value,
    )


@router.post("/documents", status_code=202)
async def upload_document(
    response: Response,
    tenant_id: Annotated[str, Form()],
    file: Annotated[UploadFile, File()],
) -> UploadResponse | DeduplicatedResponse:
    ext = _extension(file.filename)
    if ext not in ALLOWED_EXTENSIONS:
        raise HTTPException(415, "only PDF, MD and TXT files are accepted")

    sha = await _hash_file(file)

    async with session_factory() as session:
        existing = await _find_by_sha(session, tenant_id, sha)
        if existing is not None:
            return await _handle_existing(response, session, existing)

        key = f"{tenant_id}/{sha}{ext}"
        await asyncio.to_thread(_upload_to_minio, file, key)

        document = Document(
            tenant_id=tenant_id,
            content_sha256=sha,
            filename=file.filename or "",
            minio_object_key=key,
        )
        try:
            session.add(document)
            await session.flush()
            job = IngestionJob(document_id=document.id)
            session.add(job)
            await session.commit()
        except IntegrityError:
            await session.rollback()
            winner = await _find_by_sha(session, tenant_id, sha)
            if winner is None:
                raise
            return await _handle_existing(response, session, winner)

        await _publish(
            {
                "job_id": str(job.job_id),
                "document_id": str(document.id),
                "tenant_id": tenant_id,
                "minio_key": key,
            }
        )
        UPLOADS.labels("queued").inc()
        return UploadResponse(job_id=str(job.job_id), document_id=str(document.id))


@router.get("/documents/{job_id}")
async def get_job_status(job_id: str) -> JobStatusResponse:
    try:
        job_uuid = UUID(job_id)
    except ValueError as exc:
        raise HTTPException(404, "job not found") from exc
    async with session_factory() as session:
        result = await session.execute(
            select(IngestionJob, Document)
            .join(Document, IngestionJob.document_id == Document.id)
            .where(IngestionJob.job_id == job_uuid)
        )
        row = result.first()
        if row is None:
            raise HTTPException(404, "job not found")
        job, document = row
        return JobStatusResponse(
            job_id=str(job.job_id),
            document_id=str(job.document_id),
            status=document.status,
            attempt_count=job.attempt_count,
            error_message=job.error_message,
            chunk_count=document.chunk_count,
        )
