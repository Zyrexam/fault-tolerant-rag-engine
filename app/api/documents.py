import asyncio
import hashlib
import json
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

router = APIRouter(prefix="/v1")

ALLOWED_EXTENSIONS = {".pdf", ".md", ".txt"}
_CHUNK_BYTES = 1 << 20

_minio: Minio | None = None
_producer: AIOKafkaProducer | None = None
_producer_lock = asyncio.Lock()


class UploadResponse(BaseModel):
    job_id: str
    document_id: str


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


async def _hash_file(upload: UploadFile) -> str:
    digest = hashlib.sha256()
    while chunk := await upload.read(_CHUNK_BYTES):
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
        if existing is not None and existing.status == DocumentStatus.COMPLETED:
            response.status_code = 200
            return _duplicate_response()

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
            if await _find_by_sha(session, tenant_id, sha) is None:
                raise
            response.status_code = 200
            return _duplicate_response()

        await _publish(
            {
                "job_id": str(job.job_id),
                "document_id": str(document.id),
                "tenant_id": tenant_id,
                "minio_key": key,
            }
        )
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
