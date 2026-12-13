# 15 — Idempotency test

Type: task
Status: done
Blocked by: 06

## What

`tests/test_idempotency.py`, live-Postgres like `tests/test_schema.py` (throwaway database per test, `TEST_POSTGRES_DSN`, skipped/clear failure when no DB is reachable):

1. **Worker replay:** run `app.worker.consumer.process_message` twice for the same job with `_download` and `embed_documents` monkeypatched (no MinIO, no Kafka, no model), pointed at the throwaway DB. Assert after each run: `document_chunks` row count equals the chunk count, `documents.chunk_count` matches, `documents.status == COMPLETED`, and no duplicate `(document_id, chunk_index)` rows.
2. **Upload dedup:** after a document exists, `app.api.documents._find_by_sha(session, tenant_id, content_sha256)` returns that same document (the path that makes the API answer `DEDUPLICATED` and skip the job).

## Done when

The test encodes the README claim "zero duplicate chunks on re-ingest" and fails if the `ON CONFLICT (document_id, chunk_index)` upsert is removed or the dedup lookup stops matching. Passes against a live Postgres; skips cleanly (not an error) when the DB is absent.

## Notes

- Do not duplicate the upsert SQL in the test: drive the real `process_message` code path.
- `session_factory` is imported into `app.worker.consumer`, so patch it on the consumer module to the test engine's sessionmaker.
- The embedder itself re-embeds on replay by design; zero embedding spend on re-upload is enforced by the `content_sha256` dedup at upload time, which is what case 2 covers.
