## 6. Resume Bullet Points - Copy-Paste Ready (Pick 4-5, Don't Use All)

Strongest - Use These First
Built end-to-end fault-tolerant RAG engine in Python/FastAPI with Postgres + pgvector, Kafka, MinIO, and Ollama: hybrid retrieval (BM25 + vector, RRF k=60), cross-encoder reranking, citation-checked LLM synthesis, and checkpointed agent execution with resume.
Achieved 0% hallucination rate and 100% recall on a 25-question RAGAS-style eval (10 in-docs, 10 out-of-docs, 5 tricky) with real Ollama qwen2.5:1.5b and live Postgres - 10/10 in-docs answered with valid citations, 10/10 out-of-docs correctly declined.
Diagnosed and fixed 3 silent declines (30% of in-docs questions) without lowering thresholds: root cause was the LLM citing the wrong chunk index, not retrieval failure. Added citation remapping (CITATION_REMAPPED) that repairs the index when another retrieved chunk supports the sentence, improving answered rows from 9 to 12 and answer relevancy from 0.22 to 0.35.
Designed a citation-grounding gate that proves answers are supported by retrieved context: token-overlap check, echo detection, retry, and refusal. Fixed a production failure where the model conflated ERR_504_TIMEOUT (timeout code) with ESC-911 (escalation code) by disambiguating the source docs - retrieval was already correct (rerank 3.24 vs 0.30).
Built CI that actually catches failures: GitHub Actions with Postgres 16 + pgvector, Kafka, and MinIO via Docker Compose, running 102 tests (ruff + mypy + pytest) for real against Postgres. Proved it with green -> red (deliberately broken test) -> green runs.
Second Tier - Use If Space
Calibrated retrieval thresholds from measured distributions, not guesses: set min_vector_score 0.57 and min_rerank_score -9.9 at the midpoint between best out-of-docs and worst in-docs scores, then changed gate logic from AND to OR so a single strong signal passes - fixing a 0.002-margin false decline without leaking any out-of-docs questions.
Hardened API for production: X-API-Key auth (401), 10 MB streaming upload limit (413), Kafka producer graceful shutdown (PRODUCER_STOPPED), and Postgres advisory-lock resume (409 RunLocked) preventing double execution - verified with real Postgres + Ollama, including exactly one agent_steps row per step under concurrent resume.
Improved context precision from 0.70 to 0.80 by fixing data, not the model: added missing partition layout (rag.ingest.jobs 3 partitions, DLQ 1 partition) from docker-compose to docs, and made timeout vs escalation codes explicit for a 1.5B model.
One-Line Summary For LinkedIn / Project Description
Fault-tolerant RAG engine with citation-grounded answers, 0% hallucination on 25-question eval, 102 tests, CI green, and checkpointed agent execution with exactly-once resume.

