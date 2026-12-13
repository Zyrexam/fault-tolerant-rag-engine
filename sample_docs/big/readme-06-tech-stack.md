## Tech Stack
* **API & Workers:** Python 3.11, FastAPI, `aiokafka`, `asyncio`
* **Storage & Messaging:** Apache Kafka (KRaft mode), MinIO (S3), PostgreSQL 16 (`pgvector` + GIN `tsvector`)
* **Embeddings & Reranking:** FastEmbed (`bge-small-en-v1.5` + `ms-marco-MiniLM-L-6-v2` ONNX)
* **Containerization:** Docker & Docker Compose

---