import uuid

import pytest

from app.retrieval.hybrid import _Candidate, _fuse_rrf


def test_fuse_rrf_orders_by_rank_and_sums_lists() -> None:
    a, b, c = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    vec = [
        _Candidate(id=a, content="a", score=0.9),
        _Candidate(id=b, content="b", score=0.8),
        _Candidate(id=c, content="c", score=0.7),
    ]
    out = _fuse_rrf(vec, [])
    assert [r["content"] for r in out] == ["a", "b", "c"]
    assert out[0]["rrf_score"] == pytest.approx(1 / 61)


def test_fuse_rrf_sums_both_lists_and_reports_scores() -> None:
    a = uuid.uuid4()
    out = _fuse_rrf(
        [_Candidate(id=a, content="a", score=0.9)],
        [_Candidate(id=a, content="a", score=1.2)],
    )
    assert out[0]["vector_score"] == pytest.approx(0.9)
    assert out[0]["bm25_score"] == pytest.approx(1.2)
    assert out[0]["rrf_score"] == pytest.approx(2 / 61)


def test_fuse_rrf_limits_to_fusion_k_sorted_by_score() -> None:
    from app.config import settings

    candidates = [_Candidate(id=uuid.uuid4(), content=f"c{i}", score=0.1) for i in range(20)]
    out = _fuse_rrf(candidates, [])
    assert len(out) == settings.fusion_k
    scores = [r["rrf_score"] for r in out]
    assert scores == sorted(scores, reverse=True)
