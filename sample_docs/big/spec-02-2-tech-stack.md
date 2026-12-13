## 2. Tech Stack
- **Language & API:** Python 3.11+, FastAPI, Uvicorn, Pydantic v2
- **Event Streaming:** Apache Kafka (`aiokafka`) with explicit manual offset commits + Dead-Letter Topic (`rag.ingest.dlq`)
- **Object Storage:** MinIO (`minio` S3-compatible SDK) for raw document storage
- **Database & Vector/Lexical Engine:** PostgreSQL 16 with `pgvector` extension (`pgvector/pgvector:pg16`), `SQLAlchemy` async + `asyncpg`
- **Embeddings & Reranking:** `fastembed` (`BAAI/bge-small-en-v1.5` for 384-dim dense embeddings + `Xenova/ms-marco-MiniLM-L-6-v2` cross-encoder reranker)
- **Observability & Testing:** Prometheus metrics, `pytest`, `pytest-asyncio`, Docker Compose

