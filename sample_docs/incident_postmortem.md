# Incident postmortem: duplicate embeddings

On 3 March a retry storm re-embedded the same document 41 times because the
uploader did not check the content hash before publishing to Kafka. The fix was
the (tenant_id, content_sha256) unique key plus the 200 DEDUPLICATED response.

Lessons:
- Idempotency belongs at the edge, not in the worker.
- The Kafka offset commit must follow the Postgres commit.
- Alerts now fire when the DLQ grows by more than five messages in ten minutes.
