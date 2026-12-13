## 1. Overview & Business Objective
Build an event-driven document ingestion, hybrid retrieval, and durable multi-step agent workflow system. Unlike naive RAG prototypes, this system is engineered for enterprise reliability and compute efficiency:
1. **Zero Duplicate Embedding Spend:** Uses SHA-256 content hashing and idempotency keys across Kafka + Postgres so re-uploaded files or crashed workers never re-bill embedding APIs or create duplicate vector chunks.
2. **High-Precision Hybrid Retrieval:** Combines dense vector search (`pgvector`) with sparse keyword search (Postgres `tsvector` BM25-style ranking) via Reciprocal Rank Fusion (RRF) and cross-encoder reranking.
3. **Durable Checkpointed Agent Execution:** Persists every tool/LLM step of a multi-step research/QA agent in Postgres so failed workflows resume from the last completed step rather than re-running expensive prior steps.

