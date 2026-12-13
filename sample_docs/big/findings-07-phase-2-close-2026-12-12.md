## Phase 2 close (2026-12-12)

Full resume-ready evidence: `docs/phase2-evidence.md`.

| Gate | Result |
|---|---|
| local pytest (live Postgres + Ollama) | **102 passed**, ruff + mypy clean (47 files) |
| GitHub Actions on master | **green**, run 48965851878 |
| CI proof | green 48946020810 -> red 48946194554 (broken canary) -> green 48946343164 |

- Eval (25 questions, 23 chunks, qwen2.5:1.5b): faithfulness 1.00, hallucination 0.00,
  context precision 0.80, answer relevancy 0.3387 (0.722 on answered rows).
- Thresholds: `min_vector_score=0.57`, `min_rerank_score=-9.9`, citation similarity 0.35.
  Gate passes when either signal is strong; it triggers only when both fail.
- 3 silent IN-docs declines were wrong citation indexes, not retrieval misses: citations are now
  remapped to the supporting chunk (`CITATION_REMAPPED`) instead of discarded.
- 2 grounded-but-wrong answers were doc gaps: partition layout added to `architecture_guide.md`,
  timeout vs escalation codes disambiguated in `operations_runbook.txt`. 3/3 stable per question.
- Auth (X-API-Key), 10 MB upload cap, producer shutdown and advisory-lock resume are in and
  tested, except the live-producer stop path (Kafka is not exposed to the host test process).
- Limitations: thresholds calibrated on one 23-chunk corpus; CI skips `requires_ollama` tests;
  the citation check proves grounding, not correctness; relevancy is a lexical heuristic.

