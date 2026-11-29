import uuid

import pytest

from app.config import settings
from app.retrieval import hybrid
from app.retrieval.hybrid import _Candidate, _fuse_rrf, retrieve_hybrid


def _chunk(content: str, score: float = 0.5) -> _Candidate:
    return _Candidate(id=uuid.uuid4(), content=content, score=score)


def test_rrf_math_for_rank_one_and_rank_two() -> None:
    a, b = _chunk("a", 0.9), _chunk("b", 0.8)
    rank_one_both = _fuse_rrf([a], [_Candidate(id=a["id"], content="a", score=1.1)])
    assert rank_one_both[0]["rrf_score"] == pytest.approx(2 / (settings.rrf_k + 1))

    rank_two_vec = _fuse_rrf(
        [a, b],
        [
            _Candidate(id=b["id"], content="b", score=1.0),
            _Candidate(id=a["id"], content="a", score=1.1),
        ],
    )
    by_content = {r["content"]: r for r in rank_two_vec}
    assert by_content["b"]["rrf_score"] == pytest.approx(
        1 / (settings.rrf_k + 1) + 1 / (settings.rrf_k + 2)
    )


def test_both_lists_outranks_single_list_rank_one() -> None:
    only_vec, in_both = _chunk("only-vec", 0.99), _chunk("both", 0.1)
    out = _fuse_rrf([only_vec, in_both], [in_both])

    assert [r["content"] for r in out] == ["both", "only-vec"]


def test_dedupe_keeps_one_row_with_both_scores_and_zero_for_missing_list() -> None:
    shared = _chunk("shared", 0.7)
    vec_only, bm25_only = _chunk("vec-only", 0.9), _chunk("bm25-only", 1.3)
    out = _fuse_rrf(
        [vec_only, shared],
        [_Candidate(id=shared["id"], content="shared", score=1.1), bm25_only],
    )

    assert [r["content"] for r in out].count("shared") == 1
    by_content = {r["content"]: r for r in out}
    assert by_content["shared"]["vector_score"] == pytest.approx(0.7)
    assert by_content["shared"]["bm25_score"] == pytest.approx(1.1)
    assert by_content["vec-only"]["bm25_score"] == 0.0
    assert by_content["bm25-only"]["vector_score"] == 0.0


def test_empty_sources_return_no_results() -> None:
    assert _fuse_rrf([], []) == []


async def test_retrieve_hybrid_passes_candidate_k_and_fuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared = _chunk("shared", 0.9)
    vec_only = [_chunk(f"v{i}") for i in range(settings.fusion_k + 1)]
    bm25_only = [_chunk(f"b{i}") for i in range(settings.fusion_k + 1)]
    limits: list[tuple[str, int]] = []

    async def fake_vector(
        session: object,
        query_embedding: list[float],
        limit: int,
        tenant_id: str | None = None,
    ) -> list[_Candidate]:
        limits.append(("vector", limit))
        return [shared, *vec_only]

    async def fake_bm25(
        session: object,
        query_text: str,
        limit: int,
        tenant_id: str | None = None,
    ) -> list[_Candidate]:
        limits.append(("bm25", limit))
        return [shared, *bm25_only]

    monkeypatch.setattr(hybrid, "_vector_candidates", fake_vector)
    monkeypatch.setattr(hybrid, "_bm25_candidates", fake_bm25)

    out = await retrieve_hybrid(None, [0.1, 0.2], "query")  # type: ignore[arg-type]

    assert limits == [("vector", settings.candidate_k), ("bm25", settings.candidate_k)]
    assert out[0]["content"] == "shared"
    assert out[0]["rrf_score"] == pytest.approx(2 / (settings.rrf_k + 1))
    assert len(out) == settings.fusion_k
    scores = [r["rrf_score"] for r in out]
    assert scores == sorted(scores, reverse=True)
