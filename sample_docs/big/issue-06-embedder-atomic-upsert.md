# 06 — Embedder and atomic upsert

Type: task
Status: done
Blocked by: 02, 05

## What

`app/worker/embedder.py`:

- `fastembed` `BAAI/bge-small-en-v1.5`, 384-dim, batched at 32.
- One transaction for the whole document: upsert chunks with `ON CONFLICT (document_id, chunk_index) DO UPDATE`, set `documents.chunk_count`, set status `COMPLETED`, bump `ingestion_jobs.attempt_count` / `updated_at`.
- Model loaded once per process (warm), not per batch.

## Done when

Running the same job twice leaves the same chunk count and no duplicate rows; every stored vector is 384-dim; a mid-batch exception rolls back to zero chunks for that document (which is what makes 04's offset rule safe).

## Notes

`ON CONFLICT` keys on `(document_id, chunk_index)` from 02 — do not add a second uniqueness check in Python; the constraint is the idempotency guarantee.
