# Port plan — py-rag-engine (MIT) → fault-tolerant-rag-engine

Base: `base/py-rag-engine` (read-only checkout, gitignored). Our stack stays:
FastAPI, aiokafka, PostgreSQL pgvector + tsvector, MinIO, fastembed ONNX.

## Current state (2026-12-10)

- Branch `master`, clean except untracked `base/` and `decisions.tsv`.
- Tickets done: 01–11, 15, 16 (10 search API and 11 LLM client landed on master).
- Next unblocked per DAG: 12 (agent executor), 18 (retrieval benchmark), 19 (chaos dedup).
- Not present: agent executor/API/tests, benchmarks, RAGAS runner, CI workflow, metrics.
- Known debt: worker retry/DLQ has no tests; `test_schema.py` errors instead of
  skipping when Postgres is absent; Kafka producers are created but never started;
  MinIO download blocks the worker event loop; BM25 query has no match predicate.

## Gap table

| Capability | Base solves | App has | Missing |
|---|---|---|---|
| Ingestion API + MinIO | FastAPI `/documents` upload, PDF/MD loaders, chunk-level SHA-256 upsert, Bearer/local-only access gate, 10 MiB body cap | `POST /v1/documents` (tenant, streaming SHA-256, tenant dedup, MinIO raw-docs, Kafka publish, 202), `GET /v1/documents/{job_id}` | access gate + body cap from base; producer lifecycle |
| Kafka worker, manual commit + DLQ | nothing (no Kafka, no worker, inline processing) | `app/worker/consumer.py`: manual commit after DB commit, 1/2/4s retries, ParseError→DLQ, FAILED_DLQ, single transaction upsert | retry/DLQ tests; producer start/stop; non-blocking MinIO download; metrics |
| Atomic Postgres checkpoints | nothing | schema only (`agent_runs`, `agent_steps`, unique run/step) | executor, resume, API, checkpoint test (12/13/17) |
| Hybrid retrieval + rerank | HNSW cosine + GIN FTS, `websearch_to_tsquery` + `@@`, RRF, cross-encoder, `ef_search`, metadata filter, 4 API modes | async tenant-scoped vector + `plainto_tsquery` order-only BM25, RRF, fastembed cross-encoder, `/v1/search` vector/hybrid | FTS match predicate, `websearch_to_tsquery`, `ef_search`, dense+rerank mode, source/page in results |
| Checkpointed agent | query classifier/decomposer, parallel sub-query retrieval, multi-query RRF (no persistence) | LLM client + deterministic mock, checkpoint tables | steps 0–3, per-step persistence, resume, saved-call accounting, API, test |
| RAGAS eval in CI | manual RAGAS metrics (faithfulness, answer relevancy, context precision), official adapter, gold loader, EvalRunner, JSON report, CLI | nothing | eval package, gold data, retrieval benchmark, chaos/recovery benchmarks, CI job |

## Ordered steps

Each step ends with `ruff check app tests scripts`, `mypy app`, `mypy tests`, `pytest`.

0. **Hygiene (no ticket).** `.gitignore` gets `base/`; `tests/test_schema.py`
   gets the same skip-when-Postgres-absent fixture as `test_idempotency.py`.
   Files: `.gitignore`, `tests/test_schema.py`.
1. **08/10 retrieval parity.** Use `websearch_to_tsquery('english', q)` and
   `search_tsv @@ tsquery` in `_bm25_candidates`, return `[]` for blank q.
   Port from base `storage/postgres.py::fts_search`.
   Files: `app/retrieval/hybrid.py`, `tests/test_hybrid_fts.py`.
2. **08/10 ef_search + dense-rerank.** Add `ef_search` setting, apply
   `SET LOCAL hnsw.ef_search`, expose `mode="vector_rerank"` and source/page/
   chunk_index in results. Files: `app/config.py`, `app/retrieval/hybrid.py`,
   `app/api/search.py`, `tests/test_search.py`.
3. **04/14 worker hardening.** Start/stop Kafka producers in the API lifespan
   and worker loop; run MinIO download via `asyncio.to_thread`.
   Files: `app/main.py`, `app/api/documents.py`, `app/worker/consumer.py`.
4. **04 worker retry/DLQ tests.** Fake `process_message` raising ParseError and
   transient errors; assert backoff sequence, DLQ payload, FAILED_DLQ, and that
   the offset commit happens after success/DLQ. Files: `tests/test_worker_retry_dlq.py`.
5. **14 metrics.** Prometheus counters: uploads (new/dedup), worker
   (processed/failed/dlq), agent (steps executed/saved). Files: `app/metrics.py`,
   `app/api/*.py`, `app/worker/consumer.py`, `app/agent/executor.py`,
   `tests/test_metrics.py`.
6. **12 agent steps.** Port base `core/router/decomposer.py` heuristic split and
   `core/router/llm.py::call_structured` into `app/agent/steps.py`; port
   `core/router/parallel.py` + `fusion.py::multi_query_rrf` into
   `app/agent/retrieval.py` over our hybrid+rerank.
   Files: `app/agent/steps.py`, `app/agent/retrieval.py`, `tests/test_agent_steps.py`.
7. **12 checkpointed executor.** Four steps (decompose, retrieve, verify,
   synthesize); before each step read `(run_id, step_index, COMPLETED)`; persist
   JSONB output in one transaction; `saved_llm_calls`; `fail_at_step` injection;
   resume from FAILED.
   Files: `app/agent/executor.py`, `tests/test_agent_executor.py`.
8. **13 agent API.** `POST /v1/agent/run`, `POST /v1/agent/{run_id}/resume`.
   Files: `app/api/agent.py`, `app/main.py`, `tests/test_agent_api.py`.
9. **17 checkpoint test.** Inject failure at step 2, resume, assert steps 0–1 are
   never re-called and `saved_llm_calls == 2` (mutation-check by removing the
   checkpoint lookup). Files: `tests/test_agent_checkpoint.py`.
10. **18 RAGAS eval.** Port `evaluation/dataset.py`, `metrics.py`,
    `ragas_official.py`, `runner.py`, `scripts/eval_ragas.py`, `data/eval_document.md`,
    `data/eval_questions.json`; swap LM Studio embed for fastembed and dense
    search for hybrid. Files: `app/evaluation/*`, `benchmarks/eval_ragas.py`,
    `data/*`, `tests/test_evaluation.py`.
11. **18 retrieval benchmark.** `benchmarks/eval_retrieval.py`: Recall@5 + MRR
    for vector vs hybrid vs hybrid+rerank on the gold set.
12. **19/20 chaos + recovery benchmarks.** `benchmarks/chaos_dedup_test.py`,
    `benchmarks/agent_recovery_test.py`.
13. **CI.** `.github/workflows/ci.yml`: ruff, mypy app+tests, pytest, and a
    network-free RAGAS smoke with a stub judge. Optional compose-backed job.

## Attribution

MIT permits porting. When the first ported code lands, add `NOTICE` with
"Portions adapted from py-rag-engine, Copyright (c) Enoque Sousa, MIT" and a
README section linking the upstream repo and LICENSE.
