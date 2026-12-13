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

