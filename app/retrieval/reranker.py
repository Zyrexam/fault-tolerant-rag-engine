"""Cross-encoder reranker: fastembed ONNX model over fused candidates."""

import asyncio
from collections.abc import Iterable, Sequence
from typing import Protocol

from fastembed.rerank.cross_encoder import TextCrossEncoder

from app.config import settings
from app.retrieval.hybrid import RetrievalResult

_model: TextCrossEncoder | None = None


class CrossEncoder(Protocol):
    def rerank(self, query: str, documents: list[str]) -> Iterable[float]: ...


def get_model() -> TextCrossEncoder:
    global _model
    if _model is None:
        _model = TextCrossEncoder(settings.rerank_model)
    return _model


def _score(encoder: CrossEncoder, query: str, documents: list[str]) -> list[float]:
    return [float(score) for score in encoder.rerank(query, documents)]


async def rerank(
    query: str,
    results: Sequence[RetrievalResult],
    top_k: int = settings.top_k,
    encoder: CrossEncoder | None = None,
) -> list[RetrievalResult]:
    """Re-sort candidates by cross-encoder score, returning at most `top_k`."""
    if not results:
        return []
    if encoder is None:
        encoder = await asyncio.to_thread(get_model)
    scores = await asyncio.to_thread(_score, encoder, query, [r["content"] for r in results])
    ranked = sorted(zip(scores, results, strict=True), key=lambda pair: pair[0], reverse=True)
    return [{**result, "rerank_score": score} for score, result in ranked[:top_k]]
