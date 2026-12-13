## Core Engineering Highlights

* **End-to-End Idempotency & Exactly-Once Effect (`app/worker/consumer.py`):** Combines edge SHA-256 content hashing with Kafka manual offset commits (`enable_auto_commit=False`) and atomic Postgres `ON CONFLICT (document_id, chunk_index) DO UPDATE` transactions. Killing a worker container mid-batch leaves zero partial chunks or duplicate vectors.
* **Poison-Pill Isolation via Dead-Letter Queue:** Corrupt or malformed documents retry 3 times with exponential backoff before routing to `rag.ingest.dlq` with full stack traces—preventing a single bad file from stalling partition consumers.
* **Hybrid Dense + Lexical Retrieval (`app/retrieval/`):** Pure vector search struggles with exact SKUs, error codes (`ERR_504_TIMEOUT`), and policy IDs. Fusing `pgvector` cosine similarity with Postgres `ts_rank_cd` via **Reciprocal Rank Fusion (RRF)** and rescoring top candidates with `ms-marco-MiniLM-L-6-v2` closes the precision gap.
* **Durable Step-Level Agent Checkpointing (`app/agent/executor.py`):** Every step of the 4-stage reasoning pipeline (`decompose` → `retrieve` → `verify` → `synthesize`) persists its JSON output to Postgres. Calling `POST /v1/agent/{run_id}/resume` after a transient failure replays completed steps from DB at zero LLM cost.

---

