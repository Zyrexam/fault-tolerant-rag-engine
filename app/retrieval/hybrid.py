"""Hybrid search: pgvector cosine candidates fused with ts_rank_cd via RRF."""

from collections.abc import Sequence
from typing import TypedDict
from uuid import UUID

from sqlalchemy import func, literal_column, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.models import DocumentChunk


class RetrievalResult(TypedDict):
    content: str
    vector_score: float
    bm25_score: float
    rrf_score: float
    rerank_score: float


class _Candidate(TypedDict):
    id: UUID
    content: str
    score: float


async def _vector_candidates(
    session: AsyncSession,
    query_embedding: Sequence[float],
    limit: int,
    tenant_id: str | None = None,
) -> list[_Candidate]:
    dist = DocumentChunk.embedding.cosine_distance(query_embedding)
    statement = select(DocumentChunk.id, DocumentChunk.content, dist)
    if tenant_id is not None:
        statement = statement.where(DocumentChunk.tenant_id == tenant_id)
    result = await session.execute(statement.order_by(dist).limit(limit))
    return [
        _Candidate(id=chunk_id, content=content, score=1.0 - distance)
        for chunk_id, content, distance in result.all()
    ]


async def _bm25_candidates(
    session: AsyncSession,
    query_text: str,
    limit: int,
    tenant_id: str | None = None,
) -> list[_Candidate]:
    if not query_text.strip():
        return []
    # Must match the language of the generated search_tsv column.
    tsquery = func.websearch_to_tsquery(literal_column("'english'"), query_text)
    score = func.ts_rank_cd(DocumentChunk.search_tsv, tsquery)
    statement = select(DocumentChunk.id, DocumentChunk.content, score).where(
        DocumentChunk.search_tsv.op("@@")(tsquery)
    )
    if tenant_id is not None:
        statement = statement.where(DocumentChunk.tenant_id == tenant_id)
    result = await session.execute(statement.order_by(score.desc()).limit(limit))
    return [
        _Candidate(id=chunk_id, content=content, score=rank)
        for chunk_id, content, rank in result.all()
    ]


async def retrieve_vector(
    session: AsyncSession,
    query_embedding: Sequence[float],
    tenant_id: str | None = None,
    limit: int = settings.top_k,
) -> list[RetrievalResult]:
    """Top-`limit` chunks by cosine similarity (mode="vector")."""
    return [
        RetrievalResult(
            content=c["content"],
            vector_score=c["score"],
            bm25_score=0.0,
            rrf_score=0.0,
            rerank_score=0.0,
        )
        for c in await _vector_candidates(
            session, query_embedding, limit, tenant_id
        )
    ]


def _fuse_rrf(
    vec_rows: Sequence[_Candidate], bm25_rows: Sequence[_Candidate]
) -> list[RetrievalResult]:
    vec_ranks = {c["id"]: rank for rank, c in enumerate(vec_rows, start=1)}
    bm25_ranks = {c["id"]: rank for rank, c in enumerate(bm25_rows, start=1)}
    vec_scores = {c["id"]: c["score"] for c in vec_rows}
    bm25_scores = {c["id"]: c["score"] for c in bm25_rows}
    contents = {c["id"]: c["content"] for c in (*vec_rows, *bm25_rows)}

    rrf_scores: dict[UUID, float] = {}
    for ranks in (vec_ranks, bm25_ranks):
        for chunk_id, rank in ranks.items():
            rrf_scores[chunk_id] = rrf_scores.get(chunk_id, 0.0) + 1.0 / (settings.rrf_k + rank)

    top = sorted(rrf_scores, key=lambda cid: rrf_scores[cid], reverse=True)[: settings.fusion_k]
    return [
        RetrievalResult(
            content=contents[chunk_id],
            vector_score=vec_scores.get(chunk_id, 0.0),
            bm25_score=bm25_scores.get(chunk_id, 0.0),
            rrf_score=rrf_scores[chunk_id],
            rerank_score=0.0,
        )
        for chunk_id in top
    ]


async def retrieve_hybrid(
    session: AsyncSession,
    query_embedding: Sequence[float],
    query_text: str,
    tenant_id: str | None = None,
) -> list[RetrievalResult]:
    """Fused candidates: top-`candidate_k` vector + top-`candidate_k` bm25, RRF, top-`fusion_k`."""
    vec_rows = await _vector_candidates(
        session, query_embedding, settings.candidate_k, tenant_id
    )
    bm25_rows = await _bm25_candidates(
        session, query_text, settings.candidate_k, tenant_id
    )
    return _fuse_rrf(vec_rows, bm25_rows)
