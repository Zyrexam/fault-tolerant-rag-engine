import uuid
from typing import Any

from app.retrieval import hybrid


class _FakeResult:
    def __init__(self, rows: list[tuple[uuid.UUID, str, float]]) -> None:
        self._rows = rows

    def all(self) -> list[tuple[uuid.UUID, str, float]]:
        return self._rows


class _RecordingSession:
    """Captures the statement _bm25_candidates executes; no database needed."""

    def __init__(self, rows: list[tuple[uuid.UUID, str, float]]) -> None:
        self._rows = rows
        self.statement: Any = None

    async def execute(self, statement: Any) -> _FakeResult:
        self.statement = statement
        return _FakeResult(self._rows)


def _sql(statement: Any) -> str:
    return str(statement.compile(compile_kwargs={"literal_binds": True}))


async def test_bm25_candidates_match_tsquery_and_tenant() -> None:
    chunk_id = uuid.uuid4()
    session = _RecordingSession([(chunk_id, "Kafka DLQ", 0.7)])

    rows = await hybrid._bm25_candidates(session, "Kafka DLQ", 20, tenant_id="acme")  # type: ignore[arg-type]

    assert rows == [{"id": chunk_id, "content": "Kafka DLQ", "score": 0.7}]
    sql = _sql(session.statement)
    assert "@@ websearch_to_tsquery" in sql
    assert "document_chunks.tenant_id = 'acme'" in sql
    assert "LIMIT 20" in sql


async def test_bm25_candidates_without_tenant_has_no_tenant_filter() -> None:
    session = _RecordingSession([])

    await hybrid._bm25_candidates(session, "kafka", 5)  # type: ignore[arg-type]

    assert "tenant_id" not in _sql(session.statement)


async def test_bm25_candidates_blank_query_returns_empty_without_querying() -> None:
    session = _RecordingSession([])

    assert await hybrid._bm25_candidates(session, "   ", 20) == []  # type: ignore[arg-type]
    assert session.statement is None
