import uuid
from itertools import pairwise

import pytest

from app.agent.retrieval import multi_query_rrf
from app.agent.steps import _parse_lines
from app.config import settings
from app.retrieval.hybrid import _Candidate, _fuse_rrf
from app.worker.parser import ParseError, chunk_text, parse_to_text


def test_chunking_a_1200_char_paragraph_keeps_size_and_overlap() -> None:
    chunks = chunk_text("A" * 1200)

    assert [len(chunk) for chunk in chunks] == [512, 512, 304]
    assert all(len(chunk) <= settings.chunk_size for chunk in chunks)
    assert all(
        previous[-settings.chunk_overlap :] == current[: settings.chunk_overlap]
        for previous, current in pairwise(chunks)
    )


def test_exact_error_code_survives_markdown_parsing_and_chunking() -> None:
    text = parse_to_text(
        b"# Billing\nError ERR_504_TIMEOUT is retried 3 times.\n"
        b"## Escalation\nEscalate after 5 failures.",
        "a.md",
    )

    assert "ERR_504_TIMEOUT" in "".join(chunk_text(text))


def test_empty_txt_is_a_permanent_parse_error() -> None:
    with pytest.raises(ParseError):
        parse_to_text(b"", "a.txt")


def test_unsupported_type_is_a_permanent_parse_error() -> None:
    with pytest.raises(ParseError):
        parse_to_text(b"data", "a.docx")


def _candidate(content: str) -> _Candidate:
    return _Candidate(id=uuid.uuid4(), content=content, score=0.5)


def test_rrf_fuses_ranks_b_then_a_then_c() -> None:
    a, b, c = _candidate("A"), _candidate("B"), _candidate("C")

    fused = _fuse_rrf([a, b, c], [b, c, a])

    assert [result["content"] for result in fused] == ["B", "A", "C"]


def test_shared_document_outranks_a_single_list_rank_one() -> None:
    only_vector, shared = _candidate("only-vector"), _candidate("shared")

    fused = _fuse_rrf([only_vector, shared], [shared])

    assert [result["content"] for result in fused] == ["shared", "only-vector"]


def test_multi_query_rrf_puts_a_document_found_twice_first() -> None:
    fused = multi_query_rrf([["dense-hit", "twice"], ["twice", "lexical-hit"]], top_k=3)

    assert fused[0] == "twice"
    assert set(fused) == {"dense-hit", "twice", "lexical-hit"}


def test_sub_query_parsing_keeps_a_leading_year() -> None:
    assert _parse_lines("1. sub one\n- sub two\n2024 revenue?") == [
        "sub one",
        "sub two",
        "2024 revenue?",
    ]
