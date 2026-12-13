# Golden cases (docs-only preview)

Generated from `readme.md` + `spec.md` alone by a subagent that was not allowed to read the
code, so the expectations come from the documented idea of the product, not from what the
implementation happens to do. This file is local-only (`.scratch/` is gitignored); the
executable subset lives in `tests/`.

Legend for **Automated**:
- `T1` tests/test_golden_contracts.py
- `T2` tests/test_upload_flow.py
- `T3` tests/test_job_status.py
- `T4` tests/test_agent_executor.py
- `T5` tests/test_hybrid_rrf.py + tests/test_hybrid.py
- `ticket N` = belongs to the open ticket that will automate it against a live stack
- `AMBIGUOUS` = docs disagree; needs an owner decision, not a test

| ID | Area | Input | Expected | Automated |
|---|---|---|---|---|
| UPL-01 | Upload dedup | same bytes uploaded twice for one tenant | second call 200 DEDUPLICATED, embeddings skipped, no second Kafka event | T2 (endpoint with fakes); full stack in ticket 15 |
| UPL-02 | Tenant isolation | same bytes under two tenants | one document + job per tenant, no cross-tenant dedup or visibility | ticket 15 (live Postgres) |
| UPL-03 | Unsupported type | `notes.docx` | rejected, not ingested | T2 (415); AMBIGUOUS which 4xx the docs intend |
| UPL-04 | In-flight duplicate | re-upload while first is PENDING | docs conflict: dedup is only specified when COMPLETED | AMBIGUOUS |
| PRS-01 | Chunking | 1200-char single paragraph | every chunk <= 512, adjacent overlap 64, no text lost; exact count not promised by "recursive" | T1 (exact 512/512/304 for the fixed-window case) |
| PRS-02 | Parsing | Markdown containing `ERR_504_TIMEOUT` | error code survives into stored chunks | T1 |
| PRS-03 | Parsing | text-layer PDF | text extracted, chunks embedded, COMPLETED with chunk_count > 0 | ticket 15/19 (no PDF fixture in repo) |
| PRS-04 | Empty input | 0-byte TXT | docs never say: zero chunks, reject, or DLQ | T1 asserts the current choice (ParseError); AMBIGUOUS |
| RET-01 | Hybrid retrieval | chunks with an exact error code vs paraphrase | exact-code chunk in top-5 with bm25 > 0 | ticket 18 (needs DB + model) |
| RET-02 | RRF math | A(v1,b3), B(v2,b1), C(v3,b2) | order B, A, C | T1 + T5 |
| RET-03 | top-K | `top_k=3` vs `10` | docs hard-code "return top-5" but the API exposes top_k | AMBIGUOUS |
| RET-04 | Vector mode | `mode="vector"` | exactly top_k results by cosine, no BM25/RRF/rerank | T5 dispatch; ticket 18 for scores |
| KFK-01 | Manual commit | kill worker after DB commit, before offset commit | redelivery is idempotent: no duplicate chunks, job completes | ticket 19 |
| KFK-02 | Retry | two transient failures then success | 1s/2s backoff, no DLQ, COMPLETED | ticket 23 |
| KFK-03 | Poison pill | corrupt PDF | 1/2/4s retries then DLQ with stack trace, offset committed, next message processed | ticket 23 (unit) + ticket 19 (stack); AMBIGUOUS whether document or job gets FAILED_DLQ |
| AGT-01 | Agent failure | fail at step 2 | steps 0-1 COMPLETED, step 2 FAILED, no step 3, run FAILED, no answer | T4 |
| AGT-02 | Agent resume | resume AGT-01 | steps 0-1 loaded from JSONB, no LLM calls, saved_llm_calls +2, run COMPLETED | T4 |
| AGT-03 | Recovery fixture | step 2 vs step 3 injection | docs disagree on the canonical step and on what "zero replay" counts | AMBIGUOUS |
| JOB-01 | Job status | poll after upload | PENDING then COMPLETED with chunk_count equal to stored rows | T3 (response shape with fakes); ticket 15 for the real DB |
| JOB-02 | Job status | corrupt-PDF job | failed status exposed with the error message | T3 (fields); ticket 23 for the real DLQ path |

## Open questions raised by the docs-only pass

1. Unsupported file type: the docs allow only PDF/MD/TXT but never say where the rejection happens.
2. Same file re-uploaded while the first job is still running: dedup rule vs per-tenant unique hash conflict.
3. `top_k` request parameter vs the spec's hard-coded top-5 return.
4. Which record carries `FAILED_DLQ`: `documents.status` or the job.
5. Recovery benchmark: inject at step 2 (readme) or step 3 (spec), and what exactly counts as replayed.
6. Success HTTP code for a brand-new upload (202 in code, undocumented in spec).
