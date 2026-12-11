from app.agent.steps import _sanitize_citations


def test_citations_outside_the_context_are_removed() -> None:
    assert _sanitize_citations("Fact [1] and invented [99] and [2].", 2) == (
        "Fact [1] and invented and [2]."
    )


def test_zero_and_negative_like_citations_are_removed() -> None:
    assert _sanitize_citations("A [0] B [1]", 1) == "A B [1]"


def test_valid_citations_are_untouched() -> None:
    assert _sanitize_citations("Only [1] and [2]", 2) == "Only [1] and [2]"
