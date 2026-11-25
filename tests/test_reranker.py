from app.retrieval.hybrid import RetrievalResult
from app.retrieval.reranker import rerank


class FakeEncoder:
    """Stands in for the fastembed cross-encoder; no model download."""

    def __init__(self, scores: dict[str, float]) -> None:
        self.scores = scores
        self.calls: list[tuple[str, list[str]]] = []

    def rerank(self, query: str, documents: list[str]) -> list[float]:
        self.calls.append((query, list(documents)))
        return [self.scores[doc] for doc in documents]


def _result(
    content: str, *, vector: float = 0.0, bm25: float = 0.0, rrf: float = 0.0
) -> RetrievalResult:
    return RetrievalResult(
        content=content,
        vector_score=vector,
        bm25_score=bm25,
        rrf_score=rrf,
        rerank_score=0.0,
    )


async def test_rerank_orders_by_cross_encoder_score_not_rrf() -> None:
    results = [
        _result("a", rrf=0.9),
        _result("b", rrf=0.8),
        _result("c", rrf=0.7),
    ]
    encoder = FakeEncoder({"a": 0.1, "b": 0.2, "c": 0.9})

    out = await rerank("q", results, top_k=3, encoder=encoder)

    assert [r["content"] for r in out] == ["c", "b", "a"]
    assert [r["rerank_score"] for r in out] == [0.9, 0.2, 0.1]


async def test_rerank_respects_top_k() -> None:
    results = [_result("a"), _result("b"), _result("c")]
    encoder = FakeEncoder({"a": 0.5, "b": 0.1, "c": 0.9})

    out = await rerank("q", results, top_k=2, encoder=encoder)

    assert [r["content"] for r in out] == ["c", "a"]


async def test_rerank_preserves_original_scores() -> None:
    results = [_result("a", vector=0.4, bm25=1.5, rrf=0.03)]
    encoder = FakeEncoder({"a": 2.5})

    out = await rerank("q", results, encoder=encoder)

    assert out[0]["vector_score"] == 0.4
    assert out[0]["bm25_score"] == 1.5
    assert out[0]["rrf_score"] == 0.03
    assert out[0]["rerank_score"] == 2.5


async def test_rerank_empty_input_returns_empty_without_scoring() -> None:
    encoder = FakeEncoder({})

    assert await rerank("q", [], encoder=encoder) == []
    assert encoder.calls == []


async def test_rerank_scores_every_document_once() -> None:
    results = [_result("a"), _result("b"), _result("c"), _result("d")]
    encoder = FakeEncoder({"a": 0.1, "b": 0.2, "c": 0.3, "d": 0.4})

    await rerank("the query", results, encoder=encoder)

    assert len(encoder.calls) == 1
    query, documents = encoder.calls[0]
    assert query == "the query"
    assert documents == ["a", "b", "c", "d"]
    assert len(documents) == len(results)
