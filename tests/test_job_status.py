import uuid
from typing import Any

import pytest
from fastapi import HTTPException

from app.api import documents
from app.db.models import Document, DocumentStatus, IngestionJob


class _RowResult:
    def __init__(self, row: Any) -> None:
        self._row = row

    def first(self) -> Any:
        return self._row


class _JobSession:
    def __init__(self, row: Any) -> None:
        self._row = row

    async def execute(self, statement: Any) -> _RowResult:
        return _RowResult(self._row)


class _SessionContext:
    def __init__(self, session: _JobSession) -> None:
        self._session = session

    async def __aenter__(self) -> _JobSession:
        return self._session

    async def __aexit__(self, *exc: object) -> None:
        return None


def _job_and_document() -> tuple[IngestionJob, Document]:
    document = Document(
        id=uuid.uuid4(),
        tenant_id="acme",
        content_sha256="a" * 64,
        filename="guide.md",
        minio_object_key="acme/guide.md",
        status=DocumentStatus.COMPLETED,
        chunk_count=7,
    )
    job = IngestionJob(
        job_id=uuid.uuid4(),
        document_id=document.id,
        attempt_count=1,
        error_message=None,
    )
    return job, document


async def test_job_status_reports_document_progress(monkeypatch: Any) -> None:
    job, document = _job_and_document()
    monkeypatch.setattr(
        documents, "session_factory", lambda: _SessionContext(_JobSession((job, document)))
    )

    result = await documents.get_job_status(str(job.job_id))

    assert result.job_id == str(job.job_id)
    assert result.document_id == str(document.id)
    assert result.status == DocumentStatus.COMPLETED
    assert result.attempt_count == 1
    assert result.chunk_count == 7


async def test_job_status_unknown_job_is_404(monkeypatch: Any) -> None:
    monkeypatch.setattr(
        documents, "session_factory", lambda: _SessionContext(_JobSession(None))
    )

    with pytest.raises(HTTPException) as error:
        await documents.get_job_status(str(uuid.uuid4()))

    assert error.value.status_code == 404


async def test_job_status_invalid_id_is_404() -> None:
    with pytest.raises(HTTPException) as error:
        await documents.get_job_status("not-a-uuid")

    assert error.value.status_code == 404
