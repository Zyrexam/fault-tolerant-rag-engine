import asyncio
from collections.abc import Awaitable, Callable, Sequence

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.retrieval.hybrid import retrieve_hybrid
from app.retrieval.reranker import rerank
from app.worker.embedder import embed_query

RetrieveFn = Callable[[str, str], Awaitable[list[str]]]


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
    async def retrieve(tenant_id: str, query: str) -> list[str]:
        async with session_factory() as session:
            embedding = await asyncio.to_thread(embed_query, query)
            fused = await retrieve_hybrid(session, embedding, query, tenant_id=tenant_id)
            ranked = await rerank(query, fused, top_k=top_k)
        return [result["content"] for result in ranked]

    return retrieve
