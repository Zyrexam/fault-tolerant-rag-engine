import asyncio
import logging
from typing import Annotated, Literal

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db.session import get_session
from app.retrieval.hybrid import RetrievalResult, retrieve_hybrid, retrieve_vector
from app.retrieval.reranker import rerank
from app.worker.embedder import embed_query

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/v1")


class SearchRequest(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=128)
    query: str = Field(min_length=1)
    mode: Literal["vector", "hybrid"] = "hybrid"
    top_k: int = Field(default=5, ge=1, le=50)


class SearchResult(BaseModel):
    content: str
    vector_score: float
    bm25_score: float
    rrf_score: float
    rerank_score: float


class SearchResponse(BaseModel):
    mode: Literal["vector", "hybrid"]
    found: bool
    confidence: float
    results: list[SearchResult]


def _gate_results(
    results: list[RetrievalResult],
    *,
    min_vector_score: float,
    min_rerank_score: float | None = None,
) -> list[RetrievalResult]:
    """Keep a result when either signal is strong; gate only when both are weak.

    Rerank reads question and chunk together, vector is cosine only, so one
    strong signal is enough to let a result through. `min_rerank_score=None`
    means the mode has no rerank signal (vector search).
    """

    dense_support = max((result["vector_score"] for result in results), default=0.0)

    def passes(result: RetrievalResult) -> bool:
        if result["vector_score"] == 0.0 and min_rerank_score is not None:
            # BM25-only row: no semantic score, so the reranker alone is not
            # enough evidence - it is fooled by lexical overlap.
            logger.warning(
                "GATE_BM25_ONLY rerank_score=%.4f dense_support=%.4f",
                result["rerank_score"],
                dense_support,
            )
            return result["rerank_score"] >= 2.0 or (
                result["rerank_score"] >= min_rerank_score
                and dense_support >= min_vector_score
            )
        return result["vector_score"] >= min_vector_score or (
            min_rerank_score is not None and result["rerank_score"] >= min_rerank_score
        )

    gated = [result for result in results if passes(result)]
    if results and not gated:
        logger.warning(
            "GATE_TRIGGERED rerank_score=%.4f vector_score=%.4f",
            results[0]["rerank_score"],
            results[0]["vector_score"],
        )
        return []
    if gated:
        top = gated[0]
        rerank_ok = min_rerank_score is not None and top["rerank_score"] >= min_rerank_score
        vector_ok = top["vector_score"] >= min_vector_score
        reason = "both" if rerank_ok and vector_ok else ("rerank" if rerank_ok else "vector")
        logger.info(
            "GATE_PASS reason=%s rerank_score=%.4f vector_score=%.4f",
            reason,
            top["rerank_score"],
            top["vector_score"],
        )
    return gated


@router.post("/search")
async def search(
    request: SearchRequest,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> SearchResponse:
    query_embedding = await asyncio.to_thread(embed_query, request.query)
    if request.mode == "vector":
        results = await retrieve_vector(
            session,
            query_embedding,
            tenant_id=request.tenant_id,
            limit=request.top_k,
        )
        results = _gate_results(results, min_vector_score=settings.min_vector_score)
        confidence = results[0]["vector_score"] if results else 0.0
    else:
        results = await retrieve_hybrid(
            session,
            query_embedding,
            request.query,
            tenant_id=request.tenant_id,
        )
        results = await rerank(request.query, results, top_k=request.top_k)
        results = _gate_results(
            results,
            min_vector_score=settings.min_vector_score,
            min_rerank_score=settings.min_rerank_score,
        )
        confidence = results[0]["rerank_score"] if results else 0.0
    return SearchResponse(
        mode=request.mode,
        found=bool(results),
        confidence=confidence,
        results=[SearchResult(**result) for result in results],
    )
