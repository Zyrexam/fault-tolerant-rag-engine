# 17: Agent checkpoint guarantee test

**What to build:** A test that encodes the resume guarantee: inject a failure at step 2, resume, and prove steps 0-1 are not replayed. It must go red if the checkpoint lookup is removed.

**Blocked by:** 12

**Status:** ready-for-agent

- [ ] Test asserts `saved_llm_calls == 2` after resuming from a step-2 failure.
- [ ] Test asserts the mock LLM saw exactly four calls in total across both attempts (two before the failure, two after resume).
- [ ] Removing the executor's checkpoint lookup makes the test fail (mutation-checked).
- [ ] Runs against a throwaway Postgres like ticket 15, or skips cleanly when the database is absent.
