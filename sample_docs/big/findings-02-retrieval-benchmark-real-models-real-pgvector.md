## Retrieval benchmark (real models, real pgvector)

Harness: `benchmarks/eval_retrieval.py`; corpus: `sample_docs/` (Markdown, TXT, generated PDF);
metrics: Recall@1/3/5 and MRR against 32 marker-labeled questions.

Run 1 - 6 docs, 11 chunks, 14 questions (too easy, top-5 could not miss):

| mode | R@5 | MRR |
|---|---|---|
| vector | 1.0 | 0.881 |
| hybrid | 1.0 | 0.9167 |
| vector_rerank | 1.0 | 1.0 |
| hybrid_rerank | 1.0 | 1.0 |

Run 2 - 9 docs, 15 chunks, 23 questions:

| mode | R@1 | R@3 | R@5 | MRR |
|---|---|---|---|---|
| vector | 0.6522 | 0.913 | 1.0 | 0.7855 |
| hybrid | 0.6522 | 0.913 | 1.0 | 0.7855 |
| vector_rerank | 0.6957 | 0.9565 | 1.0 | 0.8297 |
| hybrid_rerank | 0.6957 | 0.9565 | 1.0 | 0.8297 |

Run 3 - 17 docs, 23 chunks, 32 questions (latest, report
`reports/eval_retrieval_20261211_034354.json`):

| mode | R@1 | R@3 | R@5 | MRR |
|---|---|---|---|---|
| vector | 0.7188 | 0.9062 | 0.9375 | 0.8031 |
| hybrid | 0.7188 | 0.9062 | 0.9375 | 0.8083 |
| vector_rerank | 0.7188 | 0.9688 | 1.0 | 0.8396 |
| hybrid_rerank | 0.7188 | 0.9688 | 1.0 | 0.8396 |

Readings:
- Reranking is the quality lever: R@5 93.75% → 100%, MRR 0.80 → 0.84; two questions missed by both
  vector and hybrid (`retry-backoff`, `dimension-error`) reach rank 2.
- Hybrid RRF adds ~nothing at this scale (+0.005 MRR, no recall change); it moves one rank-3 hit
  up and one rank-1 hit down. The corpus is barely larger than the 20-candidate cut, so RRF has
  little to choose between.
- Exact hyphenated codes (`E-2048`) are missed before rerank: `websearch_to_tsquery` tokenizes
  them poorly. Rerank rescues them.
- Caveat: 23 chunks proves the machinery, not behaviour at 10k+ chunks.

