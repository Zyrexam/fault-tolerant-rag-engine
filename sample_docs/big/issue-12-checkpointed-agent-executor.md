# 12: Checkpointed agent executor

**What to build:** An agent run executes four steps (decompose, retrieve, verify, synthesize) and checkpoints each completed step in Postgres. A run that fails mid-way resumes from the last completed step without repeating earlier LLM calls.

**Blocked by:** None (08, 09, 11 are done)

**Status:** done

- [x] A run with no failure completes all four steps and stores one row per step with status COMPLETED.
- [x] A forced step-2 failure leaves steps 0-1 COMPLETED and the run FAILED.
- [x] Resume reuses stored step-0/1 outputs and never calls the LLM for them again.
- [x] `saved_llm_calls` equals replayed steps; `total_llm_calls` counts only new calls.
- [x] Unit tests use a fake session and the mock LLM; no live Postgres or model download needed.

## Result

`app/agent/executor.py` (executor + `CheckpointStore` + Postgres store),
`app/agent/steps.py` (decompose/verify/synthesize) and `app/agent/retrieval.py`
(tenant-scoped hybrid+rerank retriever, multi-query RRF).

Proved by `tests/test_agent_executor.py` against an in-memory store and a
scripted LLM: a full run makes 3 LLM calls and stores 4 steps; a step-2 failure
leaves the run FAILED, and resuming reports `saved_llm_calls=2`,
`total_llm_calls=3`, 3 total LLM calls, and no repeated retrieval. The real
Postgres store is exercised by ticket 17. Full suite: 38 passed, 7 skipped
(Postgres-backed), ruff and mypy clean.
