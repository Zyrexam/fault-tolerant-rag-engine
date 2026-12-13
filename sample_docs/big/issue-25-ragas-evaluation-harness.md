# 25: RAGAS evaluation harness

**What to build:** The offline RAGAS evaluation from the upstream base, adapted to our stack: a gold Q&A loader, faithfulness / answer relevancy / context precision metrics judged by an OpenAI-compatible LLM, an optional official-ragas adapter with automatic fallback, a runner that ingests a document, retrieves with hybrid+rerank, generates answers, and writes a timestamped JSON report, plus a CLI with smoke and quick modes.

**Blocked by:** 18

**Status:** ready-for-agent

- [ ] The loader validates the schema version, required fields and unique question ids.
- [ ] Each metric returns a clamped [0,1] score, or None when the judge fails; it never raises.
- [ ] The runner writes per-question and aggregate metrics into one report with an overall ranking.
- [ ] Smoke mode runs one question against one configuration; quick mode runs three questions.
- [ ] Unit tests use a stub judge and fake embeddings; no network or model download.
