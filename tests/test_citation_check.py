import logging

import pytest

from app.agent.steps import _needs_citation_retry, check_citations, citation_overlap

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


RELEASE_NOTES = (
    "# Release notes\n\n## 2026.11\n- Ingestion now retries three times with exponential backoff.\n"
    "- The worker commits the Kafka offset only after the database transaction."
)


def test_a_trailing_citation_does_not_duplicate_the_sentence() -> None:
    result = check_citations("The retry uses backoff. [1]", [CHUNK])

    assert result.answer == "The retry uses backoff. [1]"
    assert result.citations == (1,)


def test_a_wrong_index_is_remapped_to_the_supporting_chunk(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        result = check_citations(
            "The worker uses backoff 1, 2, 4 seconds [1].", [RELEASE_NOTES, CHUNK]
        )

    assert result.citations == (2,)
    assert "[2]" in result.answer
    assert "[1]" not in result.answer
    assert result.found is True
    assert "CITATION_REMAPPED citation=[1] -> [2]" in caplog.text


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


def test_a_bare_citation_is_rejected(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        result = check_citations("[2]", [CHUNK])

    assert result.found is False
    assert result.citations == ()
    assert result.answer == "Not grounded in retrieved context"
    assert result.bare_rejected is True
    assert "BARE_CITATION_REJECTED citation=[2]" in caplog.text


def test_a_bare_citation_triggers_the_retry() -> None:
    assert _needs_citation_retry(check_citations("[2]", [CHUNK])) is True


def test_a_citation_after_a_claim_is_not_bare() -> None:
    result = check_citations("The retry uses backoff. [1]", [CHUNK])

    assert result.citations == (1,)
    assert result.bare_rejected is False


def test_a_supported_answer_without_a_marker_gets_the_best_citation(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING):
        result = check_citations("The worker retries with backoff 1, 2, 4 seconds.", [CHUNK])

    assert result.found is True
    assert result.citations == (1,)
    assert result.answer.endswith("[1]")
    assert "CITATION_AUTO_ADDED citation=[1]" in caplog.text


def test_an_unsupported_answer_without_a_marker_is_not_auto_cited() -> None:
    result = check_citations("The CEO's favorite color is green.", [CHUNK])

    assert result.citations == ()
    assert result.found is False


TABLE_CHUNK = (
    "| vector_rerank | 0.7188 | 0.9688 | 1.0 | 0.8396 |\n"
    "| hybrid_rerank | 0.7188 | 0.9688 | 1.0 | 0.8396 |"
)


def test_a_question_number_does_not_veto_a_supported_chunk() -> None:
    score = citation_overlap(
        "The 32-question benchmark reached 0.8396", TABLE_CHUNK, frozenset({"32"})
    )

    assert score > 0.0


def test_the_mrr_claim_is_kept_when_32_comes_from_the_question() -> None:
    claim = "The MRR reached by hybrid_rerank on the 32-question benchmark is 0.8396 [1]."

    with_question = check_citations(
        claim,
        [TABLE_CHUNK],
        question="What MRR did hybrid_rerank reach on the 32-question benchmark?",
    )
    without_question = check_citations(claim, [TABLE_CHUNK])

    assert with_question.citations == (1,)
    assert with_question.found is True
    assert without_question.citations == ()
