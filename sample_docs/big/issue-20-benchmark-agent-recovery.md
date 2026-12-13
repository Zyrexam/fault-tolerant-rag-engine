# 20: Agent recovery benchmark

**What to build:** A benchmark that runs an agent query with a forced step-2 failure, resumes it, and compares LLM calls, wall time and cost against a fresh run of the same query. It produces the numbers the README's recovery-cost claim rests on.

**Blocked by:** 13, 17

**Status:** ready-for-agent

- [ ] Reports LLM calls, wall time and estimated cost for the failed+resumed run vs a fresh run.
- [ ] Reports the saved calls and the percentage saved.
- [ ] Asserts the resumed run reuses steps 0-1 (zero replay calls).
- [ ] Runs with the mock LLM by default; a real-LLM mode is optional.
