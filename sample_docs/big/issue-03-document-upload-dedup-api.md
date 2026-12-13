# 03 — Document upload + dedup API

Type: task
Status: done
Blocked by: 02

## What

`app/api/documents.py` → `POST /v1/documents` (multipart: `tenant_id`, `file`).

1. Stream the upload through SHA-256 (never load the whole file to hash).
2. Reject anything not PDF/MD/TXT with 415.
3. Look up `(tenant_id, content_sha256)`.
   - status `COMPLETED` → **200** `{status: "DEDUPLICATED", embeddings_skipped: true}`. No MinIO write, no Kafka publish.
   - otherwise → upload bytes to MinIO `raw-docs`, insert `documents` + `ingestion_jobs` (`PENDING`), publish `{job_id, document_id, tenant_id, minio_key}` to `rag.ingest.jobs` with `acks="all"`.
4. Return **202** with `job_id` + `document_id`.
5. `GET /v1/documents/{job_id}` is ticket 07 — same module, separate ticket.

## Done when

First upload returns 202 and one Kafka message exists; the identical file uploaded again returns 200 `DEDUPLICATED` with **zero** new MinIO objects and **zero** new Kafka messages; two concurrent uploads of the same new file produce exactly one `documents` row (unique constraint must be caught, not raised to the client).

## Notes

The dedup check and the insert race. Catch `UniqueViolation` on `(tenant_id, content_sha256)` and re-read the winner instead of returning 500.
