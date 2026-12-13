## Audit merge (2026-12-11)

Real stack: Docker Compose Postgres + Kafka + MinIO + API + worker (non-root image), real ONNX
models, audit harness from the preserved report. All of these are now verified:

- Upload no longer hangs: 6/6 corpus documents COMPLETED through API -> Kafka -> worker -> pgvector.
- Completed re-upload: 200 DEDUPLICATED, no MinIO object, no Kafka offset change.
- FAILED_DLQ re-upload: 202 `RETRYING`, a new ingestion job is created (previously a lying 200).
- PENDING re-upload: 202 with the real status and existing job id, no MinIO write.
- Corrupt PDF: FAILED_DLQ, attempts=1, DLQ offset advanced, partition kept moving.
- Worker kill + duplicate Kafka payload: 315 chunks, 315 distinct indexes, attempts=2, no row
  growth. A duplicate delivery no longer flips a COMPLETED document back to PROCESSING.
- Search on 11 chunks: vector 14/14 MRR 0.881; hybrid 14/14 MRR 1.000; rerank reorders 8/14.
- Negative queries: hybrid returns 0 results for all five out-of-domain questions. Vector mode
  still returns 5 because it has no rerank stage.
- Rerank-score separation measured: relevant chunks -9.82..+8.58, out-of-domain -10.59..-11.28.
  The gate default is -10.0 (a 0.0 gate had cut hybrid recall to 9/14).
- Agent API: `POST /v1/agent/run` COMPLETED with 3 LLM calls; resume of a completed run makes 0.
- `/metrics` serves the upload, worker and agent counters.
- Benchmarks: `agent_recovery_test.py` saves 2 of 3 LLM calls; `chaos_dedup_test.py` shows
  0 chunks after the crash, 5/5 after retry, 5/5 after replay, attempt_count 3.
- Test suite with live Postgres: 79 passed.
- Docker: image builds with the non-root user, compose runs the worker, `.dockerignore` keeps
  `base/` and `.worktrees/` out of the build context (309 kB context instead of the full checkout).

