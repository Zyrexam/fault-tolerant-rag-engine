# Project Specification: Fault-Tolerant Enterprise RAG & Checkpointed Agent Engine

## 1. Overview & Business Objective
Build an event-driven document ingestion, hybrid retrieval, and durable multi-step agent workflow system. Unlike naive RAG prototypes, this system is engineered for enterprise reliability and compute efficiency:
1. **Zero Duplicate Embedding Spend:** Uses SHA-256 content hashing and idempotency keys across Kafka + Postgres so re-uploaded files or crashed workers never re-bill embedding APIs or create duplicate vector chunks.
2. **High-Precision Hybrid Retrieval:** Combines dense vector search (`pgvector`) with sparse keyword search (Postgres `tsvector` BM25-style ranking) via Reciprocal Rank Fusion (RRF) and cross-encoder reranking.
3. **Durable Checkpointed Agent Execution:** Persists every tool/LLM step of a multi-step research/QA agent in Postgres so failed workflows resume from the last completed step rather than re-running expensive prior steps.

## 2. Tech Stack
- **Language & API:** Python 3.11+, FastAPI, Uvicorn, Pydantic v2
- **Event Streaming:** Apache Kafka (`aiokafka`) with explicit manual offset commits + Dead-Letter Topic (`rag.ingest.dlq`)
- **Object Storage:** MinIO (`minio` S3-compatible SDK) for raw document storage
- **Database & Vector/Lexical Engine:** PostgreSQL 16 with `pgvector` extension (`pgvector/pgvector:pg16`), `SQLAlchemy` async + `asyncpg`
- **Embeddings & Reranking:** `fastembed` (`BAAI/bge-small-en-v1.5` for 384-dim dense embeddings + `Xenova/ms-marco-MiniLM-L-6-v2` cross-encoder reranker)
- **Observability & Testing:** Prometheus metrics, `pytest`, `pytest-asyncio`, Docker Compose

## 3. Directory Structure
```text
fault-tolerant-rag-engine/
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── .env.example
├── spec.md
├── app/
│   ├── main.py                  # FastAPI entrypoint (Ingest, Search, Agent, Job Status)
│   ├── config.py                # Settings (chunk size, Kafka brokers, MinIO, RRF weights)
│   ├── api/
│   │   ├── documents.py         # POST /v1/documents, GET /v1/documents/{job_id}
│   │   ├── search.py            # POST /v1/search (vector vs hybrid+rerank modes)
│   │   └── agent.py             # POST /v1/agent/run, POST /v1/agent/{run_id}/resume
│   ├── worker/
│   │   ├── consumer.py          # Kafka consumer with manual commit, retries & DLQ
│   │   ├── parser.py            # PDF/Markdown/TXT extraction + Fixed sliding window chunking, chunk_size=512, chunk_overlap=64 in app/worker/parser.py
│   │   └── embedder.py          # Batched local ONNX embeddings + atomic DB upsert
│   ├── retrieval/
│   │   ├── hybrid.py            # pgvector cosine + Postgres tsvector + RRF merger
│   │   └── reranker.py          # Cross-encoder top-K reranking
│   ├── agent/
│   │   ├── executor.py          # Checkpointed state-machine agent (Plan -> Retrieve -> Verify -> Synthesize)
│   │   └── llm_client.py        # OpenAI-compatible client + deterministic MockAgentLLM
│   └── db/
│       ├── models.py            # documents, ingestion_jobs, document_chunks, agent_runs, agent_steps
│       └── session.py           # Async Postgres engine + pgvector extension init
├── benchmarks/
│   ├── eval_retrieval.py        # Compares Vector-Only vs Hybrid+Rerank Recall@5 & MRR
│   ├── chaos_dedup_test.py      # Uploads 200 docs (25% dupes) + kills worker mid-batch
│   └── agent_recovery_test.py   # Injects Step-3 failure and verifies zero Step-1/2 replay
└── tests/
    ├── test_idempotency.py
    ├── test_hybrid_rrf.py
    └── test_agent_checkpoint.py
```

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

## 6. Implementation Milestones
1. **Milestone 1 (Infra & DB):** Scaffold project, `docker-compose.yml` (API, Worker, Kafka in KRaft mode, MinIO, `pgvector/pgvector:pg16`), and SQLAlchemy schema initialization.
2. **Milestone 2 (Ingestion Worker):** Implement MinIO upload, SHA-256 deduplication, Kafka producer/consumer with manual offset commit, atomic chunk upsert, and DLQ handling.
3. **Milestone 3 (Hybrid Search & Checkpointed Agent):** Implement `pgvector` + `tsvector` RRF search, cross-encoder reranker, and 4-step checkpointed agent with `/resume` endpoint.
4. **Milestone 4 (Benchmarks & Chaos Verification):** Build `eval_retrieval.py` (measuring Recall@5 lift of Hybrid+Rerank over Vector-only), `chaos_dedup_test.py` (verifying 0 duplicate chunks after `docker kill` + 100% cost saved on re-uploads), and `agent_recovery_test.py`.
