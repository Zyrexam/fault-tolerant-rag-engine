import logging
from typing import Any

from fastapi.testclient import TestClient

from app.api.search import _gate_results
from app.main import app
from app.retrieval.hybrid import RetrievalResult


def _result(content: str) -> RetrievalResult:
    return RetrievalResult(
        content=content,
        vector_score=0.8,
        bm25_score=0.7,
        rrf_score=0.03,
        rerank_score=0.9,
    )


def test_search_hybrid(monkeypatch: Any) -> None:
    captured: dict[str, object] = {}

    async def fake_hybrid(
        session: object,
        embedding: list[float],
        query: str,
        tenant_id: str | None = None,
    ) -> list[RetrievalResult]:
        captured["tenant_id"] = tenant_id
        captured["query"] = query
        captured["embedding"] = embedding
        return [_result("matched")]

    async def fake_rerank(
        query: str,
        results: list[RetrievalResult],
        top_k: int = 5,
        encoder: object | None = None,
    ) -> list[RetrievalResult]:
        captured["top_k"] = top_k
        return results[:top_k]

    monkeypatch.setattr("app.api.search.embed_query", lambda query: [0.1, 0.2])
    monkeypatch.setattr("app.api.search.retrieve_hybrid", fake_hybrid)
    monkeypatch.setattr("app.api.search.rerank", fake_rerank)

    client = TestClient(app)
    response = client.post(
        "/v1/search",
        json={
            "tenant_id": "acme",
            "query": "Kafka DLQ",
            "mode": "hybrid",
            "top_k": 3,
        },
    )

    assert response.status_code == 200
    assert response.json()["mode"] == "hybrid"
    assert response.json()["found"] is True
    assert response.json()["confidence"] == 0.9
    assert response.json()["results"][0]["content"] == "matched"
    assert captured["tenant_id"] == "acme"
    assert captured["query"] == "Kafka DLQ"
    assert captured["embedding"] == [0.1, 0.2]
    assert captured["top_k"] == 3


def test_search_vector(monkeypatch: Any) -> None:
    captured: dict[str, object] = {}

    async def fake_vector(
        session: object,
        embedding: list[float],
        tenant_id: str | None = None,
        limit: int = 5,
    ) -> list[RetrievalResult]:
        captured["tenant_id"] = tenant_id
        captured["embedding"] = embedding
        captured["limit"] = limit
        return [_result("one"), _result("two")][:limit]

    monkeypatch.setattr("app.api.search.embed_query", lambda query: [0.3])
    monkeypatch.setattr("app.api.search.retrieve_vector", fake_vector)

    client = TestClient(app)
    response = client.post(
        "/v1/search",
        json={
            "tenant_id": "acme",
            "query": "Kafka",
            "mode": "vector",
            "top_k": 1,
        },
    )

    assert response.status_code == 200
    assert [item["content"] for item in response.json()["results"]] == ["one"]
    assert captured == {"tenant_id": "acme", "embedding": [0.3], "limit": 1}


def test_search_validation() -> None:
    client = TestClient(app)
    response = client.post(
        "/v1/search",
        json={"tenant_id": "", "query": "", "mode": "hybrid"},
    )

    assert response.status_code == 422


async def test_search_hybrid_keeps_a_low_but_relevant_score(monkeypatch: Any) -> None:
    async def fake_hybrid(
        session: object,
        embedding: list[float],
        query: str,
        tenant_id: str | None = None,
    ) -> list[RetrievalResult]:
        return [_result("weak-but-real")]

    async def low_rerank(
        query: str,
        results: list[RetrievalResult],
        top_k: int = 5,
        encoder: object | None = None,
    ) -> list[RetrievalResult]:
        return [{**result, "rerank_score": -9.8} for result in results]

    monkeypatch.setattr("app.api.search.embed_query", lambda query: [0.1])
    monkeypatch.setattr("app.api.search.retrieve_hybrid", fake_hybrid)
    monkeypatch.setattr("app.api.search.rerank", low_rerank)

    response = TestClient(app).post(
        "/v1/search",
        json={"tenant_id": "acme", "query": "rrf constant", "mode": "hybrid"},
    )

    body = response.json()
    assert body["found"] is True
    assert body["confidence"] == -9.8
    assert [result["content"] for result in body["results"]] == ["weak-but-real"]


def _vector_result(content: str, score: float) -> RetrievalResult:
    return RetrievalResult(
        content=content,
        vector_score=score,
        bm25_score=0.0,
        rrf_score=0.0,
        rerank_score=0.0,
    )


def test_vector_gate_keeps_results_at_or_above_the_threshold() -> None:
    gated = _gate_results(
        [_vector_result("strong", 0.68), _vector_result("noise", 0.4)],
        min_vector_score=0.57,
    )

    assert [result["content"] for result in gated] == ["strong"]


def test_vector_gate_drops_all_and_logs_when_the_top_score_is_low(caplog: Any) -> None:
    with caplog.at_level(logging.WARNING):
        gated = _gate_results([_vector_result("noise", 0.42)], min_vector_score=0.57)

    assert gated == []
    assert "GATE_TRIGGERED" in caplog.text


def test_hybrid_gate_passes_when_only_rerank_is_strong(caplog: Any) -> None:
    result = RetrievalResult(
        content="rrf",
        vector_score=0.568,
        bm25_score=0.0,
        rrf_score=0.01,
        rerank_score=-6.82,
    )

    with caplog.at_level(logging.INFO):
        gated = _gate_results(
            [result], min_vector_score=0.57, min_rerank_score=-9.9
        )

    assert [item["content"] for item in gated] == ["rrf"]
    assert "GATE_PASS reason=rerank" in caplog.text


def test_hybrid_gate_triggers_only_when_both_signals_are_weak(caplog: Any) -> None:
    result = RetrievalResult(
        content="noise",
        vector_score=0.42,
        bm25_score=0.0,
        rrf_score=0.01,
        rerank_score=-11.0,
    )

    with caplog.at_level(logging.WARNING):
        gated = _gate_results(
            [result], min_vector_score=0.57, min_rerank_score=-9.9
        )

    assert gated == []
    assert "GATE_TRIGGERED" in caplog.text


def _bm25_only_result(content: str, rerank: float) -> RetrievalResult:
    return RetrievalResult(
        content=content,
        vector_score=0.0,
        bm25_score=1.2,
        rrf_score=0.02,
        rerank_score=rerank,
    )


def test_bm25_only_result_is_gated_when_rerank_is_weak(caplog: Any) -> None:
    with caplog.at_level(logging.WARNING):
        gated = _gate_results(
            [_bm25_only_result("lexical", -1.47), _vector_result("dense", 0.4)],
            min_vector_score=0.57,
            min_rerank_score=-9.9,
        )

    assert [item["content"] for item in gated] == ["dense"]
    assert "GATE_BM25_ONLY" in caplog.text


def test_bm25_only_result_passes_with_a_strong_rerank() -> None:
    gated = _gate_results(
        [_bm25_only_result("lexical", 2.5)], min_vector_score=0.57, min_rerank_score=-9.9
    )

    assert [item["content"] for item in gated] == ["lexical"]


def test_bm25_only_result_passes_with_dense_support() -> None:
    gated = _gate_results(
        [_bm25_only_result("lexical", -1.0), _vector_result("dense", 0.6)],
        min_vector_score=0.57,
        min_rerank_score=-9.9,
    )

    assert [item["content"] for item in gated] == ["lexical", "dense"]


async def test_search_hybrid_gates_below_threshold(monkeypatch: Any) -> None:
    async def fake_hybrid(
        session: object,
        embedding: list[float],
        query: str,
        tenant_id: str | None = None,
    ) -> list[RetrievalResult]:
        return [_result("noise")]

    async def negative_rerank(
        query: str,
        results: list[RetrievalResult],
        top_k: int = 5,
        encoder: object | None = None,
    ) -> list[RetrievalResult]:
        return [
            {**result, "rerank_score": -11.0, "vector_score": 0.4} for result in results
        ]

    monkeypatch.setattr("app.api.search.embed_query", lambda query: [0.1])
    monkeypatch.setattr("app.api.search.retrieve_hybrid", fake_hybrid)
    monkeypatch.setattr("app.api.search.rerank", negative_rerank)

    response = TestClient(app).post(
        "/v1/search",
        json={"tenant_id": "acme", "query": "capital of France", "mode": "hybrid"},
    )

    body = response.json()
    assert body["found"] is False
    assert body["confidence"] == 0.0
    assert body["results"] == []
