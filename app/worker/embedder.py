from fastembed import TextEmbedding

from app.config import settings

_model: TextEmbedding | None = None


def get_model() -> TextEmbedding:
    global _model
    if _model is None:
        _model = TextEmbedding(settings.embed_model)
    return _model


def embed_documents(texts: list[str]) -> list[list[float]]:
    if not texts:
        return []
    vectors = [
        [float(value) for value in vector]
        for vector in get_model().embed(texts, batch_size=settings.embed_batch_size)
    ]
    return vectors


def embed_query(text: str) -> list[float]:
    vectors = embed_documents([text])
    if not vectors:
        raise ValueError("query embedding cannot be empty")
    return vectors[0]
