# Architecture guide

## Ingestion
Documents are uploaded to `POST /v1/documents` with a tenant id. The API streams
the file through SHA-256, stores the raw bytes in the MinIO bucket `raw-docs`,
and publishes `{job_id, document_id, tenant_id, minio_key}` to the Kafka topic
`rag.ingest.jobs` with `acks=all`.

Kafka topic layout: `rag.ingest.jobs` has 3 partitions and `rag.ingest.dlq` has
1 partition; both use replication factor 1.

## Worker
The worker consumes `rag.ingest.jobs` with auto-commit disabled. It parses,
chunks, embeds and writes all chunks in one Postgres transaction before the
Kafka offset is committed. Transient failures retry with backoff 1, 2, 4 seconds.
A poison document is published to `rag.ingest.dlq` and marked `FAILED_DLQ`.

## Retrieval
Chunks live in `document_chunks` with a 384-dimension pgvector column and a
generated tsvector column. Dense search uses an HNSW cosine index; lexical
search uses a GIN index and `ts_rank_cd`. The two ranked lists are fused with
Reciprocal Rank Fusion using `k = 60`, then the top candidates are re-scored by
a cross-encoder.

## Agent
Each agent step is checkpointed in `agent_steps`. Resuming a failed run reads
the completed step outputs from Postgres instead of calling the model again.
