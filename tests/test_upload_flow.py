import hashlib
import io
import uuid
from typing import Any

from fastapi import Response, UploadFile
from fastapi.testclient import TestClient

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
    def __init__(self, existing: Document | None = None) -> None:
        self.existing = existing
        self.added: list[object] = []

    def add(self, obj: object) -> None:
        self.added.append(obj)

    def add_all(self, objects: list[object]) -> None:
        self.added.extend(objects)

    async def flush(self) -> None:
        for obj in self.added:
            if isinstance(obj, Document) and obj.id is None:
                obj.id = uuid.uuid4()

    async def execute(self, statement: Any) -> _ScalarResult:
        return _ScalarResult(self.existing)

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


def _completed_document() -> Document:
    return Document(
        id=uuid.uuid4(),
        tenant_id="acme",
        content_sha256=SHA,
        filename="notes.txt",
        minio_object_key=f"acme/{SHA}.txt",
        status=DocumentStatus.COMPLETED,
    )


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
    session = _RecordingSession(existing=_completed_document())
    monkeypatch.setattr(documents, "session_factory", lambda: _SessionContext(session))

    def forbidden(*args: object) -> None:
        raise AssertionError("deduplicated upload must not write to MinIO")

    async def forbidden_publish(payload: dict[str, str]) -> None:
        raise AssertionError("deduplicated upload must not publish to Kafka")

    monkeypatch.setattr(documents, "_upload_to_minio", forbidden)
    monkeypatch.setattr(documents, "_publish", forbidden_publish)

    response = Response()
    result = await documents.upload_document(response, tenant_id="acme", file=_upload())

    assert response.status_code == 200
    assert result.model_dump() == {"status": "DEDUPLICATED", "embeddings_skipped": True}
    assert session.added == []


def test_upload_rejects_an_unsupported_extension() -> None:
    client = TestClient(app)

    response = client.post(
        "/v1/documents",
        data={"tenant_id": "acme"},
        files={"file": ("notes.docx", b"data", "application/octet-stream")},
    )

    assert response.status_code == 415
