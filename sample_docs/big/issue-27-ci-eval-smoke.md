# 27: CI eval smoke

**What to build:** A CI job that runs the RAGAS harness in smoke mode with a deterministic stub judge and fake embeddings, so the evaluation path is exercised on every change without network access or model downloads.

**Blocked by:** 25, 26

**Status:** ready-for-agent

- [ ] CI runs the eval smoke with a stub judge and fake embeddings.
- [ ] The smoke asserts the exact report values the stub produces, so a metric regression fails the job.
- [ ] No network access and no model download are required.
