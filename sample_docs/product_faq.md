# Product FAQ

**What happens when I upload the same file twice?**
The second upload returns HTTP 200 with status DEDUPLICATED and
embeddings_skipped true. No new object is written to MinIO and no Kafka event is
published.

**How do I know when a document is searchable?**
Poll `GET /v1/documents/{job_id}`. It reports PENDING, PROCESSING, COMPLETED or
FAILED_DLQ along with chunk_count, attempt_count and the last error message.

**How big are chunks?**
Chunks are 512 characters with 64 characters of overlap.

**Which file types are accepted?**
PDF, Markdown and plain text. Anything else is rejected with HTTP 415.
