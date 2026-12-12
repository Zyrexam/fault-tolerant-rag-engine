from app.agent.steps import check_citations

CONTEXT = "Transient failures retry with backoff 1, 2, 4 seconds before giving up."


def test_citations_outside_the_context_are_removed() -> None:
    result = check_citations("The backoff is 1, 2, 4 seconds [1] and invented [99].", [CONTEXT])

    assert "[99]" not in result.answer
    assert result.citations == (1,)


def test_zero_citations_are_removed() -> None:
    result = check_citations("backoff [0] and [1]", [CONTEXT])

    assert "[0]" not in result.answer
    assert result.citations == (1,)


def test_valid_citations_are_untouched() -> None:
    result = check_citations("backoff [1] and retry [2]", [CONTEXT, CONTEXT])

    assert result.answer == "backoff [1] and retry [2]"
    assert result.citations == (1, 2)
