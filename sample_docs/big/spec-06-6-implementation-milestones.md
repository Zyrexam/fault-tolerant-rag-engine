## 6. Implementation Milestones
1. **Milestone 1 (Infra & DB):** Scaffold project, `docker-compose.yml` (API, Worker, Kafka in KRaft mode, MinIO, `pgvector/pgvector:pg16`), and SQLAlchemy schema initialization.
2. **Milestone 2 (Ingestion Worker):** Implement MinIO upload, SHA-256 deduplication, Kafka producer/consumer with manual offset commit, atomic chunk upsert, and DLQ handling.
3. **Milestone 3 (Hybrid Search & Checkpointed Agent):** Implement `pgvector` + `tsvector` RRF search, cross-encoder reranker, and 4-step checkpointed agent with `/resume` endpoint.
4. **Milestone 4 (Benchmarks & Chaos Verification):** Build `eval_retrieval.py` (measuring Recall@5 lift of Hybrid+Rerank over Vector-only), `chaos_dedup_test.py` (verifying 0 duplicate chunks after `docker kill` + 100% cost saved on re-uploads), and `agent_recovery_test.py`.
