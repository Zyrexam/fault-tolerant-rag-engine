# 18: Retrieval benchmark

**What to build:** A benchmark that scores retrieval quality on a small gold set: Recall@5 and MRR for vector-only, hybrid RRF, and hybrid+rerank, printed side by side with the deltas. This is the evidence behind the README's retrieval-lift claim.

**Blocked by:** None (10 is done)

**Status:** ready-for-agent

- [ ] Gold set maps each question to its known relevant chunk ids.
- [ ] Reports Recall@5 and MRR per mode plus the delta of each mode over vector-only.
- [ ] Runs against the compose stack; skips cleanly when Postgres or the models are absent.
- [ ] No model download happens in unit mode.
