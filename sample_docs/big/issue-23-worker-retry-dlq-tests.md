# 23: Worker retry and DLQ tests

**What to build:** The missing coverage for the worker's failure policy: transient retries with 1/2/4s backoff, permanent failures straight to the DLQ, and offset commits only after the database transaction or the DLQ handoff.

**Blocked by:** None (04 is done)

**Status:** ready-for-agent

- [ ] A ParseError goes to the DLQ on the first attempt with no backoff sleep.
- [ ] Transient errors sleep 1s, 2s, 4s (monkeypatched) and then go to the DLQ on the fourth failure.
- [ ] A transient error followed by success commits without touching the DLQ.
- [ ] The DLQ path sets FAILED_DLQ plus the error message and still commits the offset.
- [ ] The test asserts the offset commit happens after the DB transaction, never before.
