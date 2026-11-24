import io
from pathlib import Path

from pypdf import PdfReader

from app.config import settings


class ParseError(Exception):
    """Raised when a document cannot be parsed or is empty — permanent failure."""


def parse_to_text(data: bytes, filename: str) -> str:
    ext = Path(filename or "").suffix.lower()
    text = ""
    if ext == ".pdf":
        try:
            reader = PdfReader(io.BytesIO(data))
            text = "".join(page.extract_text() or "" for page in reader.pages)
        except Exception as exc:
            raise ParseError(f"unreadable PDF: {filename}") from exc
    elif ext in {".md", ".txt"}:
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ParseError(f"unreadable text: {filename}") from exc
    else:
        raise ParseError(f"unsupported file type: {filename}")
    if not text.strip():
        raise ParseError(f"empty document: {filename}")
    return text


def chunk_text(text: str, chunk_size: int | None = None, overlap: int | None = None) -> list[str]:
    size = settings.chunk_size if chunk_size is None else chunk_size
    ov = settings.chunk_overlap if overlap is None else overlap
    if ov >= size:
        raise ValueError("overlap must be smaller than chunk_size")
    chunks = []
    start = 0
    while start < len(text):
        end = min(start + size, len(text))
        chunks.append(text[start:end])
        if end >= len(text):
            break
        start += size - ov
    return chunks
