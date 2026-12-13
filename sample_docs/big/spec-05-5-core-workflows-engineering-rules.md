## 5. Core Workflows & Engineering Rules

### 5.1 Idempotent Kafka Ingestion Pipeline (`app/api/documents.py` & `app/worker/consumer.py`)
1. **Upload & Deduplicate at Edge:**
   - Compute streaming `SHA-256` hash of uploaded file (`PDF`, `MD`, or `TXT`).
   - Query `documents` for `(tenant_id, content_sha256)`. If status is `COMPLETED`, immediately return HTTP `200` with `status="DEDUPLICATED"` and `embeddings_skipped=True` (zero Kafka/embedding cost).
   - Otherwise, upload raw bytes to MinIO bucket `raw-docs`, insert `documents` + `ingestion_jobs` (`PENDING`), and publish event `{job_id, document_id, tenant_id, minio_key}` to Kafka topic `rag.ingest.jobs` with `acks="all"`.
2. **Crash-Safe Worker Processing:**
   - Disable Kafka auto-commit (`enable_auto_commit=False`).
   - Worker fetches file from MinIO, parses text, splits into overlapping chunks (`512` chars, `64` overlap), generates local ONNX embeddings in batches of 32, and writes all chunks + sets `documents.status = COMPLETED` inside a **single atomic Postgres transaction**.
   - Commit Kafka offset **only after** the Postgres transaction commits.
   - On transient error: retry up to 3 times with exponential backoff (`1s, 2s, 4s`). On permanent failure (e.g., corrupt PDF): publish payload + stack trace to `rag.ingest.dlq`, mark job `FAILED_DLQ`, and commit offset so bad files never block the partition.

### 5.2 Hybrid Search + Reranking (`app/retrieval/`)
- **`mode="vector"`:** Top-K cosine similarity via `pgvector`.
- **`mode="hybrid"`:**
  1. Fetch top-20 candidates via `pgvector` cosine distance.
  2. Fetch top-20 candidates via Postgres `ts_rank_cd(search_tsv, websearch_to_tsquery(:q))`, filtered by `search_tsv @@ tsquery`.
  3. Fuse scores using **Reciprocal Rank Fusion**: `RRF_score = 1/(60 + rank_vec) + 1/(60 + rank_bm25)`.
  4. Pass top-15 fused candidates through `Xenova/ms-marco-MiniLM-L-6-v2` cross-encoder and return top-5 with individual `vector_score`, `bm25_score`, `rrf_score`, and `rerank_score`.

### 5.3 Checkpointed Multi-Step Agent (`app/agent/executor.py`)
- Executes a 4-step workflow for complex questions:
  - **Step 0 (`decompose_query`):** Breaks user query into 2–3 targeted sub-queries.
  - **Step 1 (`hybrid_retrieve`):** Runs hybrid retrieval + reranking across sub-queries.
  - **Step 2 (`fact_verify`):** Checks retrieved context for contradictions/missing citations (supports simulated fault injection `fail_at_step=2` for testing).
  - **Step 3 (`synthesize_answer`):** Generates final cited answer.
- **Resume Guarantee:** Before executing any `step_index`, query `agent_steps` for `(run_id, step_index, status='COMPLETED')`. If found, load `output_json` directly from Postgres and increment `saved_llm_calls` instead of calling the LLM again.

