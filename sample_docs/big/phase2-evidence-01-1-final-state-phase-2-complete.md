## 1. Final State (Phase 2 Complete)

Tests: 102 passed (ruff clean, mypy clean on 47 files) with live Postgres + live Ollama
CI: GitHub Actions green (Python 3.12, Postgres 16 + pgvector, Kafka, MinIO via docker compose)
CI proof: green -> red (deliberately broken test) -> green (canary reverted). Runs: 48946020810 green, 48946194554 red, 48946343164 green
Eval (25 questions, 23 chunks, qwen2.5:1.5b): Faithfulness 1.00, Hallucination rate 0.00, Context Precision 0.80, Answer Relevancy 0.34 (0.72 on answered rows only)
IN docs: 10/10 answered (0 declined), NOT-in-docs: 10/10 correctly declined (0 leaked), TRICKY: 2/5 answered, 3/5 declined
Thresholds (final): min_vector_score = 0.57, min_rerank_score = -9.9, CITATION_SIMILARITY_THRESHOLD = 0.35 (unchanged)
Gate logic (final): PASS if rerank >= -9.9 OR vector >= 0.57, GATE_TRIGGERED only if BOTH fail

