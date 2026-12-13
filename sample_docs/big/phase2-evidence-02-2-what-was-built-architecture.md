## 2. What Was Built (Architecture)

End-to-end RAG: document upload -> chunking (fixed sliding window 512 characters / 64 overlap) -> embeddings (pgvector) -> hybrid retrieval (BM25 + vector, RRF k=60 fusion) -> cross-encoder rerank (candidate_k=20, fusion_k=15, top_k=5) -> LLM synthesis (Ollama) -> citation check + retry -> gate + refusal
Agent executor with checkpoint / resume: Postgres-backed agent_steps, advisory lock to prevent double execution
Fault tolerance: DLQ topic rag.ingest.dlq, retry backoff 1, 2, 4 seconds, dedup returns HTTP 200 with status DEDUPLICATED, producer shutdown with PRODUCER_STOPPED log
API hardening: X-API-Key auth (401 without/wrong key, /healthz open), 10 MB upload body limit (413), concurrent resume lock (409 RunLocked)

