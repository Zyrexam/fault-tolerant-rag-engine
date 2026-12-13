# 02 — DB schema and session

Type: task
Status: done
Blocked by: 01

## What

`app/db/models.py` — the five tables from spec §4:

- `documents`: UUID pk, `tenant_id` (indexed), `content_sha256` str(64) **unique with tenant_id**, filename, `minio_object_key`, status enum (`PENDING`/`PROCESSING`/`COMPLETED`/`DEDUPLICATED`/`FAILED_DLQ`), `chunk_count` default 0, `created_at`.
- `ingestion_jobs`: `job_id` pk, `document_id` fk, `attempt_count` default 0, `error_message` nullable, `updated_at`.
- `document_chunks`: UUID pk, `document_id` fk **on delete cascade**, `tenant_id` (indexed), `chunk_index`, `content`, `embedding` `Vector(384)`, `search_tsv` TSVECTOR derived from `content`, **unique (document_id, chunk_index)**.
- `agent_runs`: `run_id` pk, `tenant_id`, `query`, status (`RUNNING`/`FAILED`/`COMPLETED`), `final_answer` nullable, `total_llm_calls` / `saved_llm_calls` default 0.
- `agent_steps`: UUID pk, `run_id` fk, `step_index`, `step_name`, `input_json`/`output_json` JSONB, status (`COMPLETED`/`FAILED`), `duration_ms`, `created_at`, **unique (run_id, step_index)**.

Indexes: HNSW cosine on `embedding`, GIN on `search_tsv`. `app/db/session.py`: async engine + `CREATE EXTENSION IF NOT EXISTS vector` on startup, then create-all.

## Done when

Fresh volume + app boot creates all tables and both indexes; `\d document_chunks` shows the HNSW and GIN indexes; inserting a chunk with a 384-dim vector succeeds and `search_tsv` is populated without the caller touching it; a second row with the same `(document_id, chunk_index)` violates the constraint.

## Notes

Prefer a generated column for `search_tsv` (Postgres 16 supports it) over a trigger — fewer moving parts. Trigger only if a generated column can't express the config.

## Result

Proved against the live Postgres, not a proxy:

- `pytest`: 7 passed (5 schema tests on a throwaway database per test).
- `scripts/verify_stack.py`: PASS 5 tables, hnsw + gin indexes, /healthz 200.
- Real catalog output: `CREATE INDEX ... USING hnsw (embedding vector_cosine_ops) WITH (m='16', ef_construction='64')` and `USING gin (search_tsv)`.
- `search_tsv` is a generated `tsvector` column; `ts_rank_cd` scores it without the caller writing it.

Correction made during proof: schema-per-test isolation silently measured an empty schema, because `search_path = test_x,public` let the inspector see the public tables and skip creation. Switched to a throwaway database per test, which exercises `init_db` exactly as production does.
