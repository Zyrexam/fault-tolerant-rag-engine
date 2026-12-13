# 14: Prometheus metrics

**What to build:** Prometheus counters for the three pipelines, exposed at `/metrics`: document uploads (new vs deduplicated), worker outcomes (processed, failed, dead-lettered), and agent steps (executed vs replayed from checkpoint).

**Blocked by:** 03, 04, 12

**Status:** ready-for-agent

- [ ] `/metrics` exposes upload, worker and agent counters.
- [ ] A deduplicated upload increments only the dedup counter, never the new-upload counter.
- [ ] A worker success increments processed; a DLQ handoff increments failed and dead-lettered.
- [ ] A resumed agent run increments replayed steps.
- [ ] Tests assert counter deltas on real code paths, not just that metric names exist.
