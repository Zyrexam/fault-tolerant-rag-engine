# Fault-Tolerant Enterprise RAG & Checkpointed Agent Engine

> **Event-driven document ingestion, hybrid vector+lexical retrieval, and durable checkpointed multi-step AI agent orchestration** built on Apache Kafka, PostgreSQL (`pgvector` + `tsvector`), and MinIO.

[![Python 3.11+](https://shields.io)](https://python.org)
[![Apache Kafka](https://shields.io)](https://apache.org)
[![PostgreSQL pgvector](https://shields.io)](https://github.com)
[![Docker](https://shields.io)](https://docker.com)

---

## Business Impact & Benchmark Results

> *Note: Numbers marked `[DEMO]` represent baseline target metrics from evaluation harnesses (`benchmarks/eval_retrieval.py` & `chaos_dedup_test.py`). Replace with your exact benchmark output after running.*

> *Numbers below are measured on the sample corpus (`benchmarks/eval_retrieval.py`, 23 chunks, 32 questions) unless marked otherwise. Retrieval figures are Recall@5 / MRR.*

| Business Metric | Naive RAG Pipeline | This Engine | Business Impact |
| :--- | :--- | :--- | :--- |
| **Duplicate Re-Upload / Retry Cost** | Re-embed every upload | SHA-256 dedup returns `200 DEDUPLICATED`; no MinIO write, no Kafka event (verified against the real stack) | **No re-embedding on identical content** |
| **Data Loss on Worker Crash** | Lost in-memory jobs / partial writes | 315-chunk document killed mid-batch: 315 distinct chunks after restart, no duplicates (audit run) | **No partial chunk set** |
| **Retrieval Quality (Recall@5)** | 93.8% (vector only), MRR 0.803 | 100% (hybrid + rerank), MRR 0.840 | **+6.2 pts Recall@5, +0.037 MRR** |
| **Hybrid Fusion Alone** | — | Recall@5 93.8%, MRR 0.808 | **No recall lift over dense on this corpus; rerank is the lever** |
| **Failed Agent Recovery** | Re-runs all 3 LLM steps | Resumes from the failed step: 2 of 3 LLM calls saved | **66.7% recovery cost reduction** |
| **Ingestion Throughput** | Sequential blocking API | Batched ONNX embeddings, async API | **Not benchmarked yet** |

---

## System Architecture

```text
  Document Upload (PDF/MD/TXT)
              │
              ▼
  ┌─────────────────────────┐     SHA-256 Match?     ┌─────────────────────────────┐
  │   Ingestion API         ├───────────────────────►│ HTTP 200 DEDUPLICATED       │
  │   (FastAPI)             │     (Yes: Completed)   │ (\$0 Embedding Cost Saved)   │
  └───────────┬─────────────┘                        └─────────────────────────────┘
              │ (No: New Content)
              ▼
  ┌─────────────────────────┐     ┌────────────────────────────────────────────────┐
  │  MinIO Object Storage   │     │  Apache Kafka (Topic: rag.ingest.jobs)         │
  │  (Raw Immutable Blobs)  │     │  • Explicit manual offset commits              │
  └───────────┬─────────────┘     │  • Exponential backoff + rag.ingest.dlq        │
              │                   └───────────────────────┬────────────────────────┘
              │                                           │
              └─────────────────────┬─────────────────────┘
                                    ▼
                    ┌────────────────────────────────────────────────────────────────────────────────────────────┐
                    │  Crash-Safe Ingestion Worker                                                               │
                    │  • Fixed sliding window chunking, chunk_size=512, chunk_overlap=64 in app/worker/parser.py │
                    │  • Batched ONNX embeddings                                                                 │
                    │  • Single ACID DB transaction                                                              │
                    └──────────────────────────────────────────────┬─────────────────────────────────────────────┘
                                    ▼
  ┌────────────────────────────────────────────────────────────────────────────────┐
  │                        PostgreSQL 16 (Unified Storage)                         │
  │  • document_chunks: pgvector (HNSW Cosine) + tsvector (GIN BM25 Lexical)       │
  │  • agent_runs & agent_steps: Durable JSONB step checkpoints                    │
  └─────────────────────────────────┬──────────────────────────────────────────────┘
                                    │
         ┌──────────────────────────┴──────────────────────────┐
         ▼                                                     ▼
  ┌─────────────────────────────────────┐       ┌──────────────────────────────────┐
  │  Hybrid Search + Rerank Pipeline    │       │  Checkpointed 4-Step Agent       │
  │  1. Top-20 Dense + Top-20 BM25      │       │  [Step 0: Decompose] ──► Saved   │
  │  2. Reciprocal Rank Fusion (RRF)    │       │  [Step 1: Retrieve]  ──► Saved   │
  │  3. Cross-Encoder Top-5 Rerank      │       │  [Step 2: Verify]    ──► Fail!   │
  └─────────────────────────────────────┘       │     └─► /resume skips Steps 0-1  │
                                                └──────────────────────────────────┘
```

---

## Core Engineering Highlights

* **End-to-End Idempotency & Exactly-Once Effect (`app/worker/consumer.py`):** Combines edge SHA-256 content hashing with Kafka manual offset commits (`enable_auto_commit=False`) and atomic Postgres `ON CONFLICT (document_id, chunk_index) DO UPDATE` transactions. Killing a worker container mid-batch leaves zero partial chunks or duplicate vectors.
* **Poison-Pill Isolation via Dead-Letter Queue:** Corrupt or malformed documents retry 3 times with exponential backoff before routing to `rag.ingest.dlq` with full stack traces—preventing a single bad file from stalling partition consumers.
* **Hybrid Dense + Lexical Retrieval (`app/retrieval/`):** Pure vector search struggles with exact SKUs, error codes (`ERR_504_TIMEOUT`), and policy IDs. Fusing `pgvector` cosine similarity with Postgres `ts_rank_cd` via **Reciprocal Rank Fusion (RRF)** and rescoring top candidates with `ms-marco-MiniLM-L-6-v2` closes the precision gap.
* **Durable Step-Level Agent Checkpointing (`app/agent/executor.py`):** Every step of the 4-stage reasoning pipeline (`decompose` → `retrieve` → `verify` → `synthesize`) persists its JSON output to Postgres. Calling `POST /v1/agent/{run_id}/resume` after a transient failure replays completed steps from DB at zero LLM cost.

---

## Quickstart

### 1. Start Infrastructure & Workers
```bash
git clone https://github.com
cd fault-tolerant-rag-engine
cp .env.example .env
docker compose up -d --build
```

### 2. Ingest a Document & Verify Deduplication
```bash
# First upload: Queued to Kafka -> Embedded -> Stored in pgvector
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=acme-corp" \
  -F "file=@sample_docs/architecture_guide.pdf"

# Re-uploading the exact same file: Instant deduplication (\$0 compute)
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=acme-corp" \
  -F "file=@sample_docs/architecture_guide.pdf"
```

### 3. Run Hybrid Search vs. Vector-Only Search
```bash
curl -X POST http://localhost:8000/v1/search \
  -H "Content-Type: application/json" \
  -d '{"tenant_id": "acme-corp", "query": "How does Kafka DLQ handle ERR_504?", "mode": "hybrid", "top_k": 5}'
```

---

## Reproducing Benchmarks & Chaos Tests

```bash
# 1. Measure Recall@5 & MRR improvement (Vector-only vs Hybrid RRF + Cross-Encoder)
docker compose exec api python benchmarks/eval_retrieval.py

# 2. Chaos Test: Upload 200 docs (25% duplicates) + hard-kill worker mid-processing
docker compose exec api python benchmarks/chaos_dedup_test.py

# 3. Agent Recovery Test: Inject failure at Step 2 & verify Step 0-1 LLM calls are skipped on resume
docker compose exec api python benchmarks/agent_recovery_test.py
```

---

## Tech Stack
* **API & Workers:** Python 3.11, FastAPI, `aiokafka`, `asyncio`
* **Storage & Messaging:** Apache Kafka (KRaft mode), MinIO (S3), PostgreSQL 16 (`pgvector` + GIN `tsvector`)
* **Embeddings & Reranking:** FastEmbed (`bge-small-en-v1.5` + `ms-marco-MiniLM-L-6-v2` ONNX)
* **Containerization:** Docker & Docker Compose

---