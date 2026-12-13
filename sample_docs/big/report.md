# Production Audit: Fault-Tolerant RAG Engine

Date: 2026-12-11
Commit audited: `b5a7700` (master, app code unchanged during the audit)
Audit worktree: `.worktrees/audit-rag`, branch `audit/rag-production`
Nothing was committed. Main checkout was not modified.

## What the project claims

Sources: `readme.md`, `spec.md`, `sample_docs/`.

1. Upload -> SHA-256 dedup -> MinIO -> Kafka -> worker -> chunk -> embed -> pgvector + tsvector, atomically.
2. Duplicate upload returns `200 DEDUPLICATED`, no MinIO write, no Kafka event, no embedding cost.
3. Manual Kafka commit + idempotent upsert: a killed worker loses nothing and creates no duplicate chunks.
4. Poison pills retry with backoff and land in `rag.ingest.dlq` with `FAILED_DLQ`, never blocking the partition.
5. Hybrid retrieval = dense top-20 + BM25 top-20 -> RRF -> cross-encoder rerank -> top-5.
6. Checkpointed 4-step agent with `/v1/agent/run` and `/v1/agent/{run_id}/resume`, replaying finished steps at zero LLM cost.
7. Recall@5 lift from hybrid + rerank (`82.5%` vs `64.0%`), 540 docs/min, 66.7% recovery cost reduction. These are marked `[DEMO]`.

## How it was tested

- Real stack: FastAPI + worker in Docker Compose, Apache Kafka 3.9, MinIO, PostgreSQL 16 + pgvector, real `bge-small-en-v1.5` ONNX embeddings and real `ms-marco-MiniLM-L-6-v2` cross-encoder.
- Real project documents (`sample_docs/`), including the PDF. Index rebuilt from scratch (`TRUNCATE` + re-ingest) before the audit.
- Public HTTP API for ingestion/search/status, SQL for what actually landed, Kafka offsets for message accounting.
- Harness: `audit/harness.py`, `audit/edge_cases.py`, `audit/citation_check.py`.

## What works (with evidence)

### Ingestion, chunking, embedding, storage
6/6 documents COMPLETED through the real API and worker (5 MD/TXT + 1 PDF). 11 chunks total, e.g.

```
[PASS] architecture_guide.md (1135 bytes, 2.8s)
  api: status=COMPLETED chunk_count=3 attempts=1 error=None
  db : {'status': 'COMPLETED', 'chunk_count': 3, 'chunks': 3, 'distinct_indexes': 3,
        'min_len': 239, 'max_len': 512, 'embedding_dim': 384, 'embedding_norm': 1.0}
```

### Deduplication of completed documents
Re-upload of `architecture_guide.md`:

```
http=200 body={'status': 'DEDUPLICATED', 'embeddings_skipped': True}
db before={'documents': 6, 'ingestion_jobs': 6, 'document_chunks': 11, ...}
db after ={'documents': 6, 'ingestion_jobs': 6, 'document_chunks': 11, ...}
kafka rag.ingest.jobs end offset before=7 after=7
```

Tenant scoping works: the same bytes uploaded as another tenant created a new document with 3 chunks.

### Crash safety and idempotency
140 KB real document (315 chunks), worker killed while PROCESSING, restarted, then the exact same Kafka payload delivered twice:

```
api: status=COMPLETED chunk_count=315 attempts=1
db : chunks=315 distinct_indexes=315 chunk_count=315
rows before duplicate delivery={'documents': 9, 'ingestion_jobs': 9, 'document_chunks': 326, ...}
rows after  duplicate delivery={'documents': 9, 'ingestion_jobs': 9, 'document_chunks': 326, ...}
```

No lost job, no duplicate chunks.

### Hybrid retrieval + rerank
14 gold questions over the ingested corpus:

```
vector   recall@5=14/14 mrr=0.881
hybrid   recall@5=14/14 mrr=1.000
rerank changed the order on 13/14 queries
```

The cross-encoder is genuinely active, not a no-op (scores are real logits, e.g. +4.78 for a direct hit vs -11 for unrelated).

### Tenant isolation
`tenant='not-a-tenant'` returned `[]` while the same query for the real tenant returned chunks.

### Agent checkpointing (library level, real Postgres)
Failure injected at step 2, then resume:

```
after failure: llm_calls=1 retrievals=2
resume outcome: status=COMPLETED total_llm_calls=3 saved_llm_calls=2
llm calls after resume=3 (step 0 not replayed), retrievals after resume=2 (step 1 not replayed)
```

### Poison-pill DLQ (after the fix described below)
```
[PASS] corrupt.pdf
  api: status=FAILED_DLQ attempts=0 error=ParseError: unreadable PDF: corrupt.pdf
  db : chunks=0
  kafka rag.ingest.dlq end offset before=1 after=2
```

## What is broken (with evidence)

### 1. CRITICAL: ingestion API hangs forever; Kafka producer is never started
`app/api/documents.py` creates `AIOKafkaProducer(...)` but never calls `await producer.start()`. `send_and_wait()` waits on metadata that never arrives.

```
POST /v1/documents (curl)  -> no response for >120 s
documents row: PENDING, chunk_count 0; ingestion_jobs row created
kafka rag.ingest.jobs end offset: 0 (nothing published)
probe: PUBLISH TIMED OUT after 10.0s (producer never started)
```

The unit suite mocks `_publish`, so all 62 tests pass while the real upload endpoint cannot complete a single request.

### 2. CRITICAL: DLQ path has the same bug; a poison pill blocks the partition forever
`app/worker/consumer.py` also creates a producer without starting it, so `send_to_dlq()` hangs. Observed: `corrupt.pdf` stuck in `PROCESSING`, no DLQ message, worker blocked, offset uncommitted. This directly contradicts the README claim that a bad file never stalls the partition.

### 3. Re-uploading a FAILED document lies: `200 DEDUPLICATED` although nothing is searchable
After a document is `FAILED_DLQ`, the same file is answered with:

```
re-upload of the FAILED document: HTTP 200 body={'status': 'DEDUPLICATED', 'embeddings_skipped': True}
document is still FAILED_DLQ with 0 chunks
```

No retry happens and the document never becomes searchable. `PENDING`/`PROCESSING` re-uploads take the same `IntegrityError -> DEDUPLICATED` path (and still write to MinIO first, contradicting the FAQ).

### 4. Blocking ONNX embedding starves Kafka heartbeats
`embed_documents()` runs synchronously inside the async consumer. On the 315-chunk document the worker logged:

```
Heartbeat failed: local member_id was not recognized; resetting and re-joining group
Heartbeat session expired - marking coordinator dead
Marking the coordinator dead (node 1) for group rag-ingest-workers.
```

The group lost its member, the document was re-processed, the status flapped back to `PROCESSING` after it was already `COMPLETED`, and offsets lagged until the worker re-joined. The idempotent upsert saved data integrity, but throughput and status accuracy suffer, and a slower machine or larger document makes it worse.

### 5. `attempt_count` does not count attempts
A document that went through the full failure path to the DLQ reports `attempts=0`. It is incremented only after a successful commit, never on retries or failures.

## What is faked or missing

| Claim | Reality |
| --- | --- |
| `POST /v1/agent/run`, `POST /v1/agent/{run_id}/resume` | Both return HTTP 404. No `app/api/agent.py`, no agent router in `app/main.py`. The agent is a library only. |
| Real answer generation / "answers are based on docs" | No real LLM is configured anywhere. Only `MockAgentLLM` exists; it echoes input by default. The grounding claim cannot be exercised in this deployment. |
| Citations are real | `synthesize_answer` asks the model for `[n]`, and nothing validates it. With only 2 retrieved contexts the executor stored `"The answer is [99], which does not exist in the context."` verbatim as the final answer. |
| Confidence scoring | Missing entirely. Only occurrence of "citation" in `app/` is the verify prompt. `SearchResult` has no confidence field, and there is no score threshold or "not found" state. Negative queries ("capital of France", "Kubernetes ingress", "CEO salary") all returned 5 chunks with cosine 0.38-0.55 and rerank scores around -11. The reranker separates them well, but nothing acts on it. |
| Prometheus metrics / observability | `GET /metrics` -> 404. `prometheus-client` is a dependency but unused. |
| `chaos_dedup_test.py`, `agent_recovery_test.py` | Do not exist. Only `benchmarks/eval_retrieval.py` exists. |
| Recall@5 lift 64.0% -> 82.5% `[DEMO]` | Not reproduced. Real run on the snapshot (9 docs, 15 chunks, 23 questions): `vector` and `hybrid` are identical (R@5 1.0, MRR 0.7855), and `vector_rerank`/`hybrid_rerank` are identical (R@5 1.0, MRR 0.8297). On this corpus hybrid adds zero lift; only the reranker helps. The corpus is tiny, so R@5 saturates. |
| 540 docs/min, 66.7% recovery cost cut | No harness exists; unverified `[DEMO]` numbers. |

## Proposed pipeline fixes (in the audit worktree, uncommitted)

`app/api/documents.py` and `app/worker/consumer.py`: lazily start the producer once under an `asyncio.Lock` before `send_and_wait`. This makes upload and DLQ work (verified end to end above).

Still recommended and NOT fixed:
- On an existing non-COMPLETED document, return its real status/job instead of `DEDUPLICATED`, and retry `FAILED_DLQ` documents.
- Move embedding (and reranking) to `asyncio.to_thread` in the worker so Kafka heartbeats keep running.
- Increment `attempt_count` on every attempt.
- Add a relevance gate/confidence field (the rerank score is already a strong separator).
- Add citation validation against the retrieved context.
- Expose the agent API and configure a real LLM, or stop advertising them.
- Add a `/metrics` endpoint or drop the dependency.

## Reproduce

From `.worktrees/audit-rag`, with the compose stack running:

```
python audit/harness.py ingest
python audit/harness.py search
python audit/harness.py negative
python audit/harness.py dlq
python audit/harness.py crash
python audit/harness.py agent
python audit/edge_cases.py
python audit/citation_check.py
python benchmarks/eval_retrieval.py --modes vector hybrid vector_rerank hybrid_rerank
```

Note: the main checkout was being edited by another process during the audit (`sample_docs/` grew from 6 to 17 files, `benchmarks/eval_retrieval.py` changed). Everything above is pinned to the worktree snapshot of `b5a7700` plus 9 sample documents.
