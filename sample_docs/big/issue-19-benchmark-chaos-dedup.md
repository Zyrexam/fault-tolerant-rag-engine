# 19: Chaos dedup benchmark

**What to build:** A chaos script that uploads 200 documents with 25% duplicates, hard-kills the worker mid-batch, restarts it, and checks the two durability claims: no partial or duplicate chunks, and a re-upload of identical content costs zero embeddings.

**Blocked by:** None (06, 07 are done)

**Status:** ready-for-agent

- [ ] Every document ends with either zero chunks or exactly `chunk_count` chunks.
- [ ] No duplicate `(document_id, chunk_index)` rows exist after the kill and restart.
- [ ] Re-uploading an identical file returns DEDUPLICATED with no new MinIO object and no new Kafka message.
- [ ] Script exits non-zero with a readable report when an invariant breaks; skips cleanly without the stack.
