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

