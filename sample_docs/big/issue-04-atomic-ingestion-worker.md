# 04 — Atomic ingestion worker

Type: task
Status: done
Blocked by: 02

## What

`app/worker/consumer.py` — aiokafka consumer, `enable_auto_commit=False`.

- Fetch the object from MinIO by `minio_key`, mark document `PROCESSING`.
- Hand text to 05 (parse/chunk) and 06 (embed/upsert).
- Commit the offset **only after** the Postgres transaction commits.
- Transient failure → retry 3× with backoff 1s, 2s, 4s.
- Permanent failure (corrupt PDF, unsupported type) → publish payload + stack trace to `rag.ingest.dlq`, set job `FAILED_DLQ` + `error_message`, commit the offset so the partition keeps moving.

## Done when

`docker kill` the worker mid-batch, restart: the document has either zero chunks or all `chunk_count` chunks — never a partial set. A deliberately corrupt PDF lands in `rag.ingest.dlq` and the next message on the same partition is still processed.

## Notes

Keep the retry/backoff and DLQ decision in one place; 06 must not commit offsets itself.
