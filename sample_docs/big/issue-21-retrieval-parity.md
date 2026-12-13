# 21: Retrieval parity follow-up

**What to build:** Close the remaining retrieval gaps against the upstream base: a tunable `hnsw.ef_search` for vector search, a vector+rerank search mode, and result provenance (document id, filename, chunk index) so callers can cite what was returned. The FTS match predicate already landed.

**Blocked by:** None (08, 09, 10 are done)

**Status:** ready-for-agent

- [ ] Vector search applies `hnsw.ef_search` from settings; a non-positive value is rejected.
- [ ] `POST /v1/search` accepts a vector+rerank mode and reranks dense candidates.
- [ ] Every search result carries document id, filename and chunk index.
- [ ] Tests cover mode dispatch, ef_search being applied, and the provenance fields.
