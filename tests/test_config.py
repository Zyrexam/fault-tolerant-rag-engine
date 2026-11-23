import pytest
from pydantic import ValidationError

from app.config import Settings


def test_defaults_match_spec() -> None:
    s = Settings(_env_file=None)  # type: ignore[call-arg]

    assert (s.chunk_size, s.chunk_overlap, s.embed_batch_size) == (512, 64, 32)
    assert (s.rrf_k, s.candidate_k, s.fusion_k, s.top_k) == (60, 20, 15, 5)
    assert s.embed_dim == 384


def test_overlap_must_be_smaller_than_chunk() -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, chunk_size=64, chunk_overlap=64)  # type: ignore[call-arg]
