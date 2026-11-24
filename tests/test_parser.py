from itertools import pairwise

import pytest

from app.config import settings
from app.worker.parser import ParseError, chunk_text, parse_to_text


def test_parse_txt_roundtrip() -> None:
    assert parse_to_text(b"hello world", "a.txt") == "hello world"


def test_parse_md_roundtrip() -> None:
    assert parse_to_text(b"# title\nbody", "a.md") == "# title\nbody"


def test_chunks_are_byte_identical_for_same_input() -> None:
    text = "a" * 1000 + "b" * 1000
    assert chunk_text(text) == chunk_text(text)


def test_consecutive_chunks_overlap_by_configured_overlap() -> None:
    chunks = chunk_text("x" * 2000)
    assert len(chunks) > 1
    for previous, current in pairwise(chunks):
        assert previous[-settings.chunk_overlap :] == current[: settings.chunk_overlap]


def test_truncated_pdf_raises_parse_error() -> None:
    with pytest.raises(ParseError):
        parse_to_text(b"not a pdf", "a.pdf")


def test_empty_txt_raises_parse_error() -> None:
    with pytest.raises(ParseError):
        parse_to_text(b"", "a.txt")


def test_unsupported_type_raises_parse_error() -> None:
    with pytest.raises(ParseError):
        parse_to_text(b"data", "a.docx")
