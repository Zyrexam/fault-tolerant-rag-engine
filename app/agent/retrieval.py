import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.retrieval.hybrid import RetrievalResult, retrieve_hybrid
from app.retrieval.reranker import rerank
from app.worker.embedder import embed_query

logger = logging.getLogger(__name__)

RetrieveFn = Callable[[str, str], Awaitable[list[RetrievalResult]]]


def multi_query_rrf(
    ranked_lists: Sequence[Sequence[str]],
    *,
    rrf_k: int = settings.rrf_k,
    top_k: int = settings.fusion_k,
) -> list[str]:
    if rrf_k < 1:
        raise ValueError("rrf_k must be greater than zero")
    if top_k < 1:
        raise ValueError("top_k must be greater than zero")

    scores: dict[str, float] = {}
    for results in ranked_lists:
        for rank, text in enumerate(results, start=1):
            scores[text] = scores.get(text, 0.0) + 1.0 / (rrf_k + rank)
    return sorted(scores, key=lambda text: scores[text], reverse=True)[:top_k]


def make_retriever(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    top_k: int = settings.top_k,
) -> RetrieveFn:
    async def retrieve(tenant_id: str, query: str) -> list[RetrievalResult]:
        async with session_factory() as session:
            embedding = await asyncio.to_thread(embed_query, query)
            fused = await retrieve_hybrid(session, embedding, query, tenant_id=tenant_id)
            ranked = await rerank(query, fused, top_k=top_k)
        if not ranked:
            return []
        top = ranked[0]
        rerank_ok = top["rerank_score"] >= settings.min_rerank_score
        vector_ok = top["vector_score"] >= settings.min_vector_score
        if top["vector_score"] == 0.0:
            # BM25-only top chunk: no semantic score at all, and the reranker is
            # fooled by lexical overlap ("capital" city vs cost). Demand a much
            # stronger rerank score, or dense support from another candidate.
            dense_support = max(
                (result["vector_score"] for result in ranked[1:]), default=0.0
            )
            passed = top["rerank_score"] >= 2.0 or (
                rerank_ok and dense_support >= settings.min_vector_score
            )
            logger.warning(
                "GATE_BM25_ONLY rerank_score=%.4f dense_support=%.4f passed=%s",
                top["rerank_score"],
                dense_support,
                passed,
            )
            reason = "bm25"
        else:
            passed = rerank_ok or vector_ok
            reason = "both" if rerank_ok and vector_ok else ("rerank" if rerank_ok else "vector")
        if not passed:
            logger.warning(
                "AGENT_GATE_TRIGGERED top_score=%.4f rerank_score=%.4f vector_score=%.4f",
                top["rerank_score"],
                top["rerank_score"],
                top["vector_score"],
            )
            return []
        logger.info(
            "GATE_PASS reason=%s rerank_score=%.4f vector_score=%.4f",
            reason,
            top["rerank_score"],
            top["vector_score"],
        )
        return ranked

    return retrieve
