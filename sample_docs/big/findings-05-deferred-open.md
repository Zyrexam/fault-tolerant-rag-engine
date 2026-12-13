## Deferred / open

- Concurrent `resume()` can execute a step twice (needs a run claim/lease).
- `PostgresCheckpointStore` has no live-DB test yet (ticket 17).
- Ticket 21 still open: `hnsw.ef_search`, vector+rerank mode, result provenance.
- Ticket 22: Kafka producers are created but never started; MinIO download blocks the worker loop.
- Ticket 23: retry/DLQ tests. Ticket 24: API access gate and 10 MiB body cap.
- Golden-case ambiguities (see `golden-cases.md`): unsupported-type path, in-flight duplicate,
  `top_k` vs fixed top-5, which record gets FAILED_DLQ, step 2 vs 3 in the recovery benchmark,
  undocumented 202 upload code.

Resolved in Phase 2 (2026-12-12): concurrent `resume()` double execution (advisory lock, 409
`RunLocked`), API access gate and 10 MiB body cap, Kafka producer start and shutdown. Ticket 21
(`hnsw.ef_search`, vector+rerank mode, provenance) remains open.

