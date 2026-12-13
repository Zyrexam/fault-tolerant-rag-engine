# 16 — Hybrid RRF guarantee test

Type: task
Status: done
Blocked by: 08

## What

`tests/test_hybrid_rrf.py` — the guarantee file the README's hybrid-retrieval claim rests on. Extend `tests/test_hybrid.py`'s coverage without repeating its two existing cases.

- **Math:** a chunk ranked 1 in both lists scores `2 / (rrf_k + 1)`; rank 2 scores `1 / (rrf_k + 1) + 1 / (rrf_k + 2)`; `rrf_k` comes from `settings`, not a hard-coded 60.
- **Ordering:** a chunk present in both lists outranks a chunk that is rank 1 in only one list (the whole point of RRF).
- **Dedupe:** a chunk in both lists appears once in the output, with both `vector_score` and `bm25_score` populated.
- **Limits:** at most `settings.fusion_k` results, sorted descending by `rrf_score`; missing-list scores are `0.0`.
- **Orchestration:** `retrieve_hybrid` fetches `settings.candidate_k` from each source and fuses them — monkeypatch `_vector_candidates` / `_bm25_candidates` and assert the limit passed and the fused output.
- **Empty:** both sources empty → `[]`.

## Done when

`pytest tests/test_hybrid_rrf.py` passes without a database (pure functions + monkeypatched candidate sources); ruff + mypy clean.

## Notes

Keep it DB-free — `_fuse_rrf` takes candidate dicts, no session needed.
