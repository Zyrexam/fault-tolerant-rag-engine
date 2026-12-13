# 13: Agent run and resume API

**What to build:** HTTP endpoints to start an agent run and to resume a failed one. `POST /v1/agent/run` returns the run id and status; `POST /v1/agent/{run_id}/resume` continues a failed run and returns the final answer once complete.

**Blocked by:** 12

**Status:** ready-for-agent

- [ ] Starting a run returns the run id and RUNNING or COMPLETED status.
- [ ] Resuming the failed run returns COMPLETED with the final answer.
- [ ] Resuming an unknown run is 404; resuming a completed run makes zero new LLM calls.
- [ ] Endpoint tests use the mock LLM and a fake session.
