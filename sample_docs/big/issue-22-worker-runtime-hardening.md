# 22: Worker runtime hardening

**What to build:** Kafka producers are started and stopped with the app and worker lifecycle instead of being created lazily and never started, and the worker's MinIO download no longer blocks the event loop.

**Blocked by:** None (04 is done)

**Status:** ready-for-agent

- [ ] Uploads work against a producer started at API startup; no implicit start on first send.
- [ ] Worker shutdown stops both its consumer and its DLQ producer.
- [ ] The worker downloads documents in a thread; a fake blocking client proves the loop keeps running.
- [ ] Tests cover the start/stop order and the download offload.
