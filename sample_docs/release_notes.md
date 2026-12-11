# Release notes

## 2026.11
- Ingestion now retries three times with exponential backoff.
- The worker commits the Kafka offset only after the database transaction.
- Search responses include rerank scores.

## 2026.10
- Added tenant scoping to every retrieval query.
- The DLQ consumer was removed; poison messages are inspected manually.
- Chunk overlap became configurable.
