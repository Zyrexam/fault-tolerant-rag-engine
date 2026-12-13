# 09 — Cross-encoder reranker

Type: task
Status: done
Blocked by: 08

## What

`app/retrieval/reranker.py`, replacing the placeholder:

- `fastembed` cross-encoder `settings.rerank_model` (`Xenova/ms-marco-MiniLM-L-6-v2`), loaded once per process as a lazy singleton (same shape as `app/worker/embedder.py`).
- `async def rerank(query, results, top_k=settings.top_k) -> list[RetrievalResult]`: score each `(query, content)` pair, sort descending by cross-encoder score, return `top_k` with `rerank_score` filled and `vector_score` / `bm25_score` / `rrf_score` preserved.
- Model load and scoring are blocking CPU work: run them via `asyncio.to_thread`, same as the rest of the codebase does for sync clients.
- Encoder injectable for tests: `rerank(..., encoder=None)`, default `get_model()`.

Add `rerank_score: float` to `RetrievalResult` in `app/retrieval/hybrid.py` and set `0.0` in the non-reranked constructors (`retrieve_vector`, `_fuse_rrf`).

## Done when

`pytest tests/test_reranker.py` passes with a fake encoder: output order follows cross-encoder scores (not RRF order), `top_k` respected, original scores preserved, empty input returns `[]`, and a fake encoder records exactly `len(results)` scored pairs. ruff + mypy clean.

## Notes

- `fastembed.TextCrossEncoder` is not exported at top level in fastembed 0.9.1; import from `fastembed.rerank.cross_encoder`.
- `encoder.rerank(query, documents)` returns an iterable of floats, one per document.
- The real model needs a network download. Unit tests must not depend on it; a real-model smoke call is optional.
