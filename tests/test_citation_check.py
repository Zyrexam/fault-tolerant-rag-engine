import logging

import pytest

from app.agent.steps import _needs_citation_retry, check_citations

CHUNK = (
    "Transient failures retry with backoff 1, 2, 4 seconds before the job is "
    "sent to the dead letter queue."
)


def test_literal_n_stripped(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        result = check_citations(
            "The worker retries with backoff [n] and 1, 2, 4 seconds [1].", [CHUNK]
        )

    assert "[n]" not in result.answer
    assert result.citations == (1,)
    assert result.confidence == 0.7
    assert result.literal_stripped is True
    assert "CITATION_INVALID_LITERAL" in caplog.text


def test_wrong_citation_stripped(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        result = check_citations(
            "The backoff is 10, 20, 30 seconds [1]. Retries use 1, 2, 4 [2].",
            [CHUNK, CHUNK],
        )

    assert "[1]" not in result.answer
    assert result.citations == (2,)
    assert result.confidence == 0.8
    assert "CITATION_SEMANTIC_MISMATCH citation=[1]" in caplog.text


def test_correct_citation_kept(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO):
        result = check_citations("The worker retries with backoff 1, 2, 4 seconds [1].", [CHUNK])

    assert "[1]" in result.answer
    assert result.citations == (1,)
    assert result.confidence == 1.0
    assert result.found is True
    assert result.literal_stripped is False
    assert "CITATION_KEPT citation=[1]" in caplog.text


def test_retry_is_needed_after_a_literal_placeholder() -> None:
    result = check_citations("The worker retries [n].", [CHUNK])

    assert result.literal_stripped is True
    assert _needs_citation_retry(result) is True


def test_retry_is_needed_when_no_citation_survives() -> None:
    result = check_citations("The worker retries with backoff.", [CHUNK])

    assert result.citations == ()
    assert _needs_citation_retry(result) is True


def test_retry_is_skipped_for_a_refusal_or_a_valid_citation() -> None:
    refusal = check_citations("I do not know.", [CHUNK])
    valid = check_citations("The worker retries with backoff 1, 2, 4 seconds [1].", [CHUNK])

    assert _needs_citation_retry(refusal) is False
    assert _needs_citation_retry(valid) is False
