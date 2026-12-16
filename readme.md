# Fault-Tolerant Enterprise RAG & Checkpointed Agent Engine

> **Event-driven document ingestion, hybrid vector+lexical retrieval, and durable checkpointed multi-step AI agent orchestration** built on Apache Kafka, PostgreSQL (`pgvector` + `tsvector`), and MinIO.

[![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)](https://python.org)
[![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.9-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org)
[![PostgreSQL pgvector](https://img.shields.io/badge/PostgreSQL-pgvector-4169E1?logo=postgresql&logoColor=white)](https://github.com/pgvector/pgvector)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docker.com)

---

## Business Impact & Benchmark Results

> *Retrieval figures are Recall@5 / MRR from `benchmarks/results/eval_retrieval_20261211_034354.json` (23 chunks, 32 questions). Other numbers are marked with the report that produced them.*

| Business Metric | Naive RAG Pipeline | This Engine | Business Impact |
| :--- | :--- | :--- | :--- |
| **Duplicate Re-Upload / Retry Cost** | Re-embed every upload | SHA-256 dedup returns `200 DEDUPLICATED` once the first job is COMPLETED (`202` while it is pending); no MinIO write, no Kafka event (verified against the real stack) | **No re-embedding on identical content** |
| **Data Loss on Worker Crash** | Lost in-memory jobs / partial writes | Worker docker-killed mid-batch (exit 137), then replayed: 3/3 runs reached 234/234 chunks with 0 duplicate indexes (`reports/worker_crash_test_20261216_152614.log`) | **No partial chunk set** |
| **Retrieval Quality (Recall@5)** | 93.8% (vector only), MRR 0.803 | 100% (hybrid + rerank), MRR 0.840 | **+6.2 pts Recall@5, +0.037 MRR** |
| **Hybrid Fusion Alone** | — | Recall@5 93.8%, MRR 0.808 | **No recall lift over dense on this corpus; rerank is the lever** |
| **Failed Agent Recovery** | Re-runs all 3 LLM steps | Resumes from the failed step (`benchmarks/agent_recovery_test.py`) | **Not benchmarked yet** |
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
git clone https://github.com/Zyrexam/fault-tolerant-rag-engine.git
cd fault-tolerant-rag-engine
cp .env.example .env
docker compose up -d --build
```
After `cp .env.example .env`, the one command to start everything is `docker compose up -d --build`.

### 2. Ingest a Document & Verify Deduplication
```bash
# First upload: Queued to Kafka -> Embedded -> Stored in pgvector
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=demo" \
  -F "file=@sample_docs/architecture_guide.md"

# Re-uploading the exact same file: \$0 compute, but 200 DEDUPLICATED only
# after the first job is COMPLETED; while it is still pending you get 202
curl -X POST http://localhost:8000/v1/documents \
  -F "tenant_id=demo" \
  -F "file=@sample_docs/architecture_guide.md"
```

The uploads use tenant `demo`, which is the tenant the demo page asks as, so `/demo` can answer from them.

### 3. Run Hybrid Search vs. Vector-Only Search
```bash
curl -X POST http://localhost:8000/v1/search \
  -H "Content-Type: application/json" \
  -d '{"tenant_id": "demo", "query": "How does Kafka DLQ handle ERR_504?", "mode": "hybrid", "top_k": 5}'
```

### 4. Open the demo

Ollama runs on the host: `.env.example` already sets `AGENT_LLM_MODEL=qwen2.5:1.5b` and `AGENT_LLM_BASE_URL=http://host.docker.internal:11434/v1` (use `http://127.0.0.1:11434/v1` only when the API runs on the host).

```bash
ollama pull qwen2.5:1.5b
open http://localhost:8000/demo   # Windows: start http://localhost:8000/demo
```

The demo asks questions about the uploaded docs and shows the answer with citations, per-chunk rerank/vector scores, the gate log and the verifier line.

`API_KEY` is optional. Leave it empty for an open local stack. Set it in `.env` to require `X-API-Key` on every route except `/healthz` and the `/demo` page itself; then paste the key into the demo's API key field, because `/demo/ask`, `/demo/report` and `/v1/*` all need it. The `.env.example` entry documents the variable.

---

## Verifier - deterministic code answers

For code-lookup questions (`Which timeout code sends a document to the DLQ?`), `app/agent/executor.py` extracts `ERR_*` / `ESC-*` codes from the top-3 retrieved chunks and filters them by the question's topic before synthesis. If exactly one code remains it is returned with its chunk citation and the LLM never chooses the code; zero or several codes fall back to the normal LLM path. Scope: only questions with "code" plus timeout/error/DLQ/sends/which - it does not verify prose answers.

---

## Evaluation - real stack, 81 documents / 267 chunks

`benchmarks/eval_answer.py --big` runs 52 IN, 20 NOT-in-docs and 10 TRICKY questions through the real agent with qwen2.5:1.5b and pgvector. Latest report: `benchmarks/results/eval_answer_bigcorpus_20261213_084231.json`.

| Metric | Value |
|---|---|
| IN declined | 1/52 |
| NOT-in-docs answered | 0/20 |
| Hallucination rate (NOT-in-docs) | 0.00 |
| Answer relevancy | 0.5628 |
| Context precision | 0.7692 |
| Faithfulness | 1.00 |

Manual audit of the same report: 5 of 51 IN answers were wrong or off-topic, and 5 of 10 TRICKY answers were wrong. The metrics are lexical heuristics (token overlap against the cited chunks), not human judgment. "0/20 off-topic answered" holds for this corpus and this model - it is not a general 0% hallucination claim.

---

## Known limits

- qwen2.5:1.5b: answers vary run to run, and some are grounded but wrong.
- The rerank threshold no longer separates IN from NOT at 267 chunks (IN min -8.373, NOT max -1.470).
- Thresholds were calibrated on one small corpus; they do not generalize by proof.
- CI skips the Ollama-dependent tests (`-m "not requires_ollama"`); the 4 worker fault-tolerance tests run in their own CI step.
- The crash test's log lives in the untracked `reports/` folder; the README quotes its result and file name.
- The Kafka producer stop path has no live-producer test.

---

## Reproducing Benchmarks & Chaos Tests

```bash
# 1. Measure Recall@5 & MRR improvement (Vector-only vs Hybrid RRF + Cross-Encoder)
docker compose exec api python benchmarks/eval_retrieval.py

# 2. Chaos dedup test: DB-level crash/replay - injects a failing embed, then a
#    successful replay, and asserts no duplicate chunks
docker compose exec api python benchmarks/chaos_dedup_test.py

# 3. Agent Recovery Test: Inject failure at Step 2 & verify Step 0-1 LLM calls are skipped on resume
docker compose exec api python benchmarks/agent_recovery_test.py

# 4. Worker crash test (from the host, stack up): uploads a 0.1 MB doc (234
#    chunks), docker-kills the worker mid-batch, restarts it and checks the
#    replayed chunk count, duplicate indexes and final status.
#    Result: 3/3 runs passed, 0 duplicate indexes (log in reports/, untracked).
python benchmarks/worker_crash_test.py --runs 3
```

Worker fault-tolerance tests (real Postgres, Kafka and MinIO; run from the host with the compose stack up). `docker-compose.yml` publishes Kafka on host port 29092 for exactly this:

```powershell
# once, if the clone has no venv: python -m venv .venv; .venv\Scripts\pip install -e ".[dev]"
$env:KAFKA_BOOTSTRAP="localhost:29092"; $env:MINIO_ENDPOINT="localhost:9000"
$env:POSTGRES_DSN="postgresql+asyncpg://rag:rag@127.0.0.1:5432/rag"
$env:TEST_POSTGRES_DSN=$env:POSTGRES_DSN
.venv\Scripts\pytest tests/test_worker_fault_tolerance.py -q
```

CI starts Postgres, Kafka and MinIO the same way and runs the same file in its own step.

---

## Tech Stack
* **API & Workers:** Python 3.11, FastAPI, `aiokafka`, `asyncio`
* **Storage & Messaging:** Apache Kafka (KRaft mode), MinIO (S3), PostgreSQL 16 (`pgvector` + GIN `tsvector`)
* **Embeddings & Reranking:** FastEmbed (`bge-small-en-v1.5` + `ms-marco-MiniLM-L-6-v2` ONNX)
* **Containerization:** Docker & Docker Compose

---