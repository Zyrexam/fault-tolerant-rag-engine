import hashlib
import io
import uuid
from typing import Any

from fastapi import Response, UploadFile
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY

from app.api import documents
from app.db.models import Document, DocumentStatus, IngestionJob
from app.main import app

CONTENT = b"hello world"
SHA = hashlib.sha256(CONTENT).hexdigest()


class _ScalarResult:
    def __init__(self, value: Any) -> None:
        self._value = value

    def scalars(self) -> "_ScalarResult":
        return self

    def first(self) -> Any:
        return self._value


class _RecordingSession:
    def __init__(self, *results: Any) -> None:
        self.results = list(results)
        self.added: list[object] = []

    def add(self, obj: object) -> None:
        self.added.append(obj)

    def add_all(self, objects: list[object]) -> None:
        self.added.extend(objects)

    async def flush(self) -> None:
        for obj in self.added:
            if isinstance(obj, Document) and obj.id is None:
                obj.id = uuid.uuid4()
            if isinstance(obj, IngestionJob) and obj.job_id is None:
                obj.job_id = uuid.uuid4()

    async def execute(self, statement: Any) -> _ScalarResult:
        return _ScalarResult(self.results.pop(0) if self.results else None)

    async def commit(self) -> None:
        for obj in self.added:
            if isinstance(obj, Document) and obj.id is None:
                obj.id = uuid.uuid4()
            if isinstance(obj, IngestionJob) and obj.job_id is None:
                obj.job_id = uuid.uuid4()

    async def rollback(self) -> None:
        return None


class _SessionContext:
    def __init__(self, session: _RecordingSession) -> None:
        self._session = session

    async def __aenter__(self) -> _RecordingSession:
        return self._session

    async def __aexit__(self, *exc: object) -> None:
        return None


def _upload() -> UploadFile:
    return UploadFile(filename="notes.txt", file=io.BytesIO(CONTENT))


def _document(status: DocumentStatus = DocumentStatus.COMPLETED) -> Document:
    return Document(
        id=uuid.uuid4(),
        tenant_id="acme",
        content_sha256=SHA,
        filename="notes.txt",
        minio_object_key=f"acme/{SHA}.txt",
        status=status,
    )


def _forbid_writes(monkeypatch: Any, published: list[dict[str, str]]) -> None:
    def forbidden(*args: object) -> None:
        raise AssertionError("existing document must not be written to MinIO")

    async def record(payload: dict[str, str]) -> None:
        published.append(payload)

    monkeypatch.setattr(documents, "_upload_to_minio", forbidden)
    monkeypatch.setattr(documents, "_publish", record)


async def test_upload_creates_a_job_for_the_flushed_document(monkeypatch: Any) -> None:
    session = _RecordingSession()
    monkeypatch.setattr(documents, "session_factory", lambda: _SessionContext(session))
    monkeypatch.setattr(documents, "_upload_to_minio", lambda upload, key: None)
    published: list[dict[str, str]] = []

    async def fake_publish(payload: dict[str, str]) -> None:
        published.append(payload)

    monkeypatch.setattr(documents, "_publish", fake_publish)

    response = Response()
    await documents.upload_document(response, tenant_id="acme", file=_upload())

    document = next(obj for obj in session.added if isinstance(obj, Document))
    job = next(obj for obj in session.added if isinstance(obj, IngestionJob))
    assert document.id is not None
    assert job.document_id == document.id
    assert published == [
        {
            "job_id": str(job.job_id),
            "document_id": str(document.id),
            "tenant_id": "acme",
            "minio_key": f"acme/{SHA}.txt",
        }
    ]


async def test_reupload_of_a_completed_document_skips_storage_and_kafka(
    monkeypatch: Any,
) -> None:
    session = _RecordingSession(_document())
    monkeypatch.setattr(documents, "session_factory", lambda: _SessionContext(session))
    published: list[dict[str, str]] = []
    _forbid_writes(monkeypatch, published)

    response = Response()
    before = (
        REGISTRY.get_sample_value(
            "rag_uploads_total", {"outcome": "deduplicated"}
        )
        or 0.0
    )
    result = await documents.upload_document(response, tenant_id="acme", file=_upload())

    assert response.status_code == 200
    assert result.model_dump() == {"status": "DEDUPLICATED", "embeddings_skipped": True}
    assert session.added == []
    assert published == []
    after = (
        REGISTRY.get_sample_value(
            "rag_uploads_total", {"outcome": "deduplicated"}
        )
        or 0.0
    )
    assert after == before + 1


async def test_reupload_of_a_failed_document_retries_it(monkeypatch: Any) -> None:
    failed = _document(DocumentStatus.FAILED_DLQ)
    session = _RecordingSession(failed)
    monkeypatch.setattr(documents, "session_factory", lambda: _SessionContext(session))
    monkeypatch.setattr(documents, "_upload_to_minio", lambda upload, key: None)
    published: list[dict[str, str]] = []

    async def record(payload: dict[str, str]) -> None:
        published.append(payload)

    monkeypatch.setattr(documents, "_publish", record)

    response = Response()
    result = await documents.upload_document(response, tenant_id="acme", file=_upload())

    assert isinstance(result, documents.UploadResponse)
    assert result.status == "RETRYING"
    assert result.document_id == str(failed.id)
    assert failed.status == DocumentStatus.PENDING
    assert published[0]["minio_key"] == failed.minio_object_key
    assert any(isinstance(obj, IngestionJob) for obj in session.added)


async def test_reupload_of_a_pending_document_reports_its_real_status(
    monkeypatch: Any,
) -> None:
    pending = _document(DocumentStatus.PENDING)
    job = IngestionJob(
        job_id=uuid.uuid4(), document_id=pending.id, attempt_count=0, error_message=None
    )
    session = _RecordingSession(pending, job)
    monkeypatch.setattr(documents, "session_factory", lambda: _SessionContext(session))
    published: list[dict[str, str]] = []
    _forbid_writes(monkeypatch, published)

    result = await documents.upload_document(Response(), tenant_id="acme", file=_upload())

    assert isinstance(result, documents.UploadResponse)
    assert result.status == "PENDING"
    assert result.job_id == str(job.job_id)
    assert session.added == []
    assert published == []


def test_upload_rejects_an_unsupported_extension() -> None:
    client = TestClient(app)

    response = client.post(
        "/v1/documents",
        data={"tenant_id": "acme"},
        files={"file": ("notes.docx", b"data", "application/octet-stream")},
    )

    assert response.status_code == 415
