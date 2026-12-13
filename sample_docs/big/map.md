# RAG Engine v1 — Effort Map

Source of truth for scope: [`spec.md`](../../spec.md) at the repo root (not copied here, so it can't drift).

Conventions: [`docs/agents/issue-tracker.md`](../../docs/agents/issue-tracker.md). Tickets live in `issues/`, numbered `01`–`20`. A ticket is unblocked when every file listed in its `Blocked by:` line is `resolved`.

## DAG

```text
01 infra ──┬── 02 db schema ──┬── 03 upload+dedup ──┬── 07 job status
           │                  │                     │
           │                  ├── 04 worker ────────┤
           │                  │         │           │
           │                  ├── 08 hybrid rrf ──┬─┴── 09 reranker ──┬── 10 search api
           │                  │                  │                   │
           │                  │                  └────── 16 test rrf  │
           │                  │                                      └── 18 bench eval
           │                  │
           ├── 05 parser ──────┴── 06 embedder ──┬── 15 test idempotency
           │                                     └──(19 needs 06+07)
           │
           └── 11 llm client ── 12 agent exec ──┬── 13 agent api ── 20 bench recovery
                                   │            ├── 17 test checkpoint
                                   │            └── 14 metrics
                                   └──(needs 08+09+11)

19 bench chaos  ← 06, 07
```

Port round (21–27, from the py-rag-engine comparison):

```text
18 bench eval ── 25 RAGAS harness ── 27 CI eval smoke ← 26 CI
21 retrieval parity, 22 worker hardening, 23 worker tests, 24 access gate  (independent)
```

## Ticket index

| # | Ticket | Type | Blocked by |
|---|---|---|---|
| 01 | infra-scaffold | task | — |
| 02 | db-schema-and-session | task | 01 |
| 03 | document-upload-dedup-api | task | 02 |
| 04 | atomic-ingestion-worker | task | 02 |
| 05 | parser-and-chunking | task | 01 |
| 06 | embedder-atomic-upsert | task | 02, 05 |
| 07 | job-status-endpoint | task | 03 |
| 08 | hybrid-retrieval-rrf | task | 02 |
| 09 | cross-encoder-reranker | task | 08 |
| 10 | search-api | task | 08, 09 |
| 11 | llm-client-and-mock | task | 01 |
| 12 | checkpointed-agent-executor | task | 08, 09, 11 |
| 13 | agent-api-run-resume | task | 12 |
| 14 | prometheus-metrics | task | 03, 04, 12 |
| 15 | test-idempotency | task | 06 |
| 16 | test-hybrid-rrf | task | 08 |
| 17 | test-agent-checkpoint | task | 12 |
| 18 | benchmark-eval-retrieval | task | 10 |
| 19 | benchmark-chaos-dedup | task | 06, 07 |
| 20 | benchmark-agent-recovery | task | 13, 17 |
| 21 | retrieval-parity | task | 08, 09, 10 |
| 22 | worker-runtime-hardening | task | 04 |
| 23 | worker-retry-dlq-tests | task | 04 |
| 24 | api-access-gate | task | 03 |
| 25 | ragas-evaluation-harness | task | 18 |
| 26 | ci-pipeline | task | — |
| 27 | ci-eval-smoke | task | 25, 26 |

## Decisions so far

- Spec stays at repo root; this effort dir holds only tickets.
- 01 owns every infra file (compose, Dockerfile, pyproject, `.env.example`, `app/config.py`) so 02–04 never block on env setup.
- Runtime is Podman, not Docker. Compose file keeps the `docker-compose.yml` name so `podman compose` and `docker compose` both work; only the CLI differs.
- 04 (Kafka loop) and 05/06 (parse → embed) are split because 05 is a pure function testable without a broker; 04 lands the commit/DLQ semantics first.
- 15/16/17 are separate tickets, not folded into their features, because each encodes a guarantee the README claims (zero dup chunks, RRF math, zero step replay) and should fail loudly if it regresses.
- Benchmarks are tickets, not docs work: the README's `[DEMO]` numbers stay placeholders until 18–20 run.
- `base/py-rag-engine` is a read-only upstream checkout (MIT), ignored by git. Ports are allowed; the README credits it and any copied source keeps its notice in `NOTICE`. The full plan is in `port-plan.md`.
- 21–27 extend the original 01–20 map rather than renumbering: 21 retrieval parity, 22 worker runtime, 23 worker tests, 24 access gate, 25 RAGAS, 26 CI, 27 CI eval smoke.

## Open questions

- `ts_rank_cd` is not BM25 (spec §5.2 and README call it BM25). Decide in 08: keep the term "lexical rank" or swap in a real BM25 extension.
- README says resume saves 2 of 4 steps (50%) but impact column says 66.7%. Fix whichever is wrong when 20 reports real numbers.

- 09/15/16 landed: reranker returns rerank_score (0.0 when not reranked); 15 drives the real worker path twice against a throwaway Postgres and was mutation-checked (removing the ON CONFLICT upsert turns it red); 16 is the DB-free RRF guarantee file.
- 10 landed: `POST /v1/search` supports tenant-scoped vector and hybrid retrieval, reranking, and top-K limits.

## Progress

- Done: 01-12, 15, 16. Next unblocked: 13, 14, 17 (12 is done), 18 (retrieval benchmark), 19 (chaos dedup), 21 (retrieval parity), 22 (worker hardening), 23 (worker tests), 24 (access gate), 26 (CI). Then 25 after 18, 20 after 13+17, 27 after 25+26.
