from app.api.documents import ALLOWED_EXTENSIONS, DeduplicatedResponse, _extension


def test_extension_is_lowercased() -> None:
    assert _extension("Notes.PDF") == ".pdf"


def test_extension_without_suffix_is_empty() -> None:
    assert _extension("README") == ""


def test_allowed_extensions() -> None:
    assert {".pdf", ".md", ".txt"} == ALLOWED_EXTENSIONS


def test_deduplicated_response_shape() -> None:
    response = DeduplicatedResponse(status="DEDUPLICATED", embeddings_skipped=True)
    assert response.model_dump() == {"status": "DEDUPLICATED", "embeddings_skipped": True}
