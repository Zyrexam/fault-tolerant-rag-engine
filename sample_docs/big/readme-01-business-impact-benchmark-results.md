## Business Impact & Benchmark Results

> *Note: Numbers marked `[DEMO]` represent baseline target metrics from evaluation harnesses (`benchmarks/eval_retrieval.py` & `chaos_dedup_test.py`). Replace with your exact benchmark output after running.*

> *Numbers below are measured on the sample corpus (`benchmarks/eval_retrieval.py`, 23 chunks, 32 questions) unless marked otherwise. Retrieval figures are Recall@5 / MRR.*

| Business Metric | Naive RAG Pipeline | This Engine | Business Impact |
| :--- | :--- | :--- | :--- |
| **Duplicate Re-Upload / Retry Cost** | Re-embed every upload | SHA-256 dedup returns `200 DEDUPLICATED`; no MinIO write, no Kafka event (verified against the real stack) | **No re-embedding on identical content** |
| **Data Loss on Worker Crash** | Lost in-memory jobs / partial writes | 315-chunk document killed mid-batch: 315 distinct chunks after restart, no duplicates (audit run) | **No partial chunk set** |
| **Retrieval Quality (Recall@5)** | 93.8% (vector only), MRR 0.803 | 100% (hybrid + rerank), MRR 0.840 | **+6.2 pts Recall@5, +0.037 MRR** |
| **Hybrid Fusion Alone** | — | Recall@5 93.8%, MRR 0.808 | **No recall lift over dense on this corpus; rerank is the lever** |
| **Failed Agent Recovery** | Re-runs all 3 LLM steps | Resumes from the failed step: 2 of 3 LLM calls saved | **66.7% recovery cost reduction** |
| **Ingestion Throughput** | Sequential blocking API | Batched ONNX embeddings, async API | **Not benchmarked yet** |

---

