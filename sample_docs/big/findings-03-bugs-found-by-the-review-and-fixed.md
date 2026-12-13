## Bugs found by the review and fixed

- Upload built `IngestionJob(document_id=None)` because the document was flushed before being
  added to the session; first upload would 500. Regression test: `tests/test_upload_flow.py`.
- `saved_llm_calls` inflated across repeated resumes (could exceed `total_llm_calls`). Now
  recomputed per pass from distinct replayed steps; regression test in `test_agent_executor.py`.
- Step checkpoint and run counters were two transactions. Now one; test asserts 2 statements,
  1 commit.
- Sub-query parser stripped leading digits (`2024 revenue` → `revenue`). Fixed with a list-marker regex.
- Redundant top-K slice in vector search removed; the test fake now honours `limit`.
- `spec.md` said `plainto_tsquery`, code uses `websearch_to_tsquery` + `@@`; spec updated.

