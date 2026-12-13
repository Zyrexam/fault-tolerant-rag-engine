# Handoff — fault-tolerant-rag-engine (v1)

How a new session should pick this up: run `git log --oneline -3`, then continue from the Working tree notes below. Tickets are in `issues/`; `map.md` has the DAG.

## Done

- **Tickets 01–06: all `Status: done`** (`.scratch/rag-engine-v1/issues/01..06-*.md`)
  - 01 infra scaffold — compose/Dockerfile/pyproject/.env/app/config.py
  - 02 db schema + session — app/db/models.py (documents, ingestion_jobs, document_chunks, agent_runs, agent_steps), app/db/session.py
  - 03 document upload + dedup — app/api/documents.py (`POST /v1/documents`, 200 DEDUPLICATED / 202)
  - 04 atomic ingestion worker — app/worker/consumer.py (aiokafka, manual commits)
  - 05 parser + chunking — app/worker/parser.py (512/64)
  - 06 embedder + atomic upsert — app/worker/embedder.py (fastembed BAAI/bge-small-en-v1.5)
- Commits on master: `520be3c` (upload API), `482d061` (spec changes), `fd2461b` (worker)
- Code-review fixes: all findings in the review of the last three commits done (race fix in documents.py, zip strict, verify_stack whitespace, sync-Minio off the event loop, duplicated overlap check removed).

- **Tickets 07–09, 11, 15, 16 done** (issue files exist for 09, 15, 16; 07/08/11 have none)
  - 07 job status, 08 hybrid RRF, 11 LLM client + mock — merged earlier
  - 09 cross-encoder reranker (`app/retrieval/reranker.py`, `rerank_score` on `RetrievalResult`)
  - 15 idempotency test (`tests/test_idempotency.py`, runs against live Postgres, mutation-checked)
  - 16 RRF guarantee test (`tests/test_hybrid_rrf.py`, DB-free)

## Next — new session starts here

- **Tickets 10 (search API) and 12 (agent executor)** — both unblocked by 09, independent of each other, safe to run in parallel worktrees.
- Then 13 (agent API), 14 (metrics), 17 (agent checkpoint test), 18/19/20 (benchmarks).
- Local Postgres for tests: `podman run -d --name rag-test-pg -e POSTGRES_USER=rag -e POSTGRES_PASSWORD=rag -e POSTGRES_DB=rag -p 5432:5432 pgvector/pgvector:pg16`. All 33 tests pass with it up.
- Gate to run before merging: `ruff check app tests scripts`, `mypy app`, **`mypy tests`** (strict, catches test-fake typing), `pytest tests/`.

## Working tree (uncommitted — finish or commit when starting)

- `app/api/documents.py` — dedup race fix: `session.flush()` moved inside the `try/except IntegrityError` around `flush`+`commit`
- `app/worker/consumer.py` — `zip(chunks, vectors, strict=True)` (fail loudly on count mismatch)
- `app/worker/parser.py` — removed duplicated overlap check in `chunk_text` (single validation in `Settings._overlap_within_chunk`)
- `scripts/verify_stack.py` — trailing whitespace removed

## Still not done

- Worker retry/DLQ tests: no coverage for `RETRY_BACKOFFS` (1s/2s/4s) backoff or `send_to_dlq` in `app/worker/consumer.py`. New session: write these.

## Notes for the new session

- No live stack in this environment (Postgres/Kafka/MinIO absent), so "Done when" end-to-end proofs are unrun; `pytest tests/` works (test_schema needs live PG).
