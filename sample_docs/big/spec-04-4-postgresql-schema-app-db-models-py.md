## 4. PostgreSQL Schema (`app/db/models.py`)
Enable `CREATE EXTENSION IF NOT EXISTS vector;` on startup.

1. `documents`
   - `id` (UUID, PK), `tenant_id` (str, indexed)
   - `content_sha256` (str(64), unique per tenant — enforces idempotency)
   - `filename` (str), `minio_object_key` (str), `status` (enum: `PENDING`, `PROCESSING`, `COMPLETED`, `DEDUPLICATED`, `FAILED_DLQ`)
   - `chunk_count` (int, default 0), `created_at` (timestamp)
2. `ingestion_jobs`
   - `job_id` (UUID, PK), `document_id` (UUID, FK), `attempt_count` (int, default 0)
   - `error_message` (text, nullable), `updated_at` (timestamp)
3. `document_chunks`
   - `id` (UUID, PK), `document_id` (UUID, FK, on delete cascade), `tenant_id` (str, indexed)
   - `chunk_index` (int), `content` (text)
   - `embedding` (Vector(384)) — HNSW cosine index
   - `search_tsv` (TSVECTOR, generated/updated via trigger on `content`) — GIN index
   - Unique constraint: `(document_id, chunk_index)` for crash-safe idempotent upserts
4. `agent_runs`
   - `run_id` (UUID, PK), `tenant_id` (str), `query` (text)
   - `status` (enum: `RUNNING`, `FAILED`, `COMPLETED`), `final_answer` (text, nullable)
   - `total_llm_calls` (int, default 0), `saved_llm_calls` (int, default 0)
5. `agent_steps`
   - `id` (UUID, PK), `run_id` (UUID, FK), `step_index` (int), `step_name` (str)
   - `input_json` (JSONB), `output_json` (JSONB), `status` (enum: `COMPLETED`, `FAILED`)
   - `duration_ms` (float), `created_at` (timestamp)
   - Unique constraint: `(run_id, step_index)`

