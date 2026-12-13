## Reproducing Benchmarks & Chaos Tests

```bash
# 1. Measure Recall@5 & MRR improvement (Vector-only vs Hybrid RRF + Cross-Encoder)
docker compose exec api python benchmarks/eval_retrieval.py

# 2. Chaos Test: Upload 200 docs (25% duplicates) + hard-kill worker mid-processing
docker compose exec api python benchmarks/chaos_dedup_test.py

# 3. Agent Recovery Test: Inject failure at Step 2 & verify Step 0-1 LLM calls are skipped on resume
docker compose exec api python benchmarks/agent_recovery_test.py
```

---

