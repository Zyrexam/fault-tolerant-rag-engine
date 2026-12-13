# 26: CI pipeline

**What to build:** A GitHub Actions workflow that runs the repo's real gate on every push and pull request: ruff, mypy for app and tests, and pytest.

**Blocked by:** None

**Status:** ready-for-agent

- [ ] Workflow runs on push and pull request.
- [ ] Lint, app type-check, test type-check and pytest are separate steps so a failure names its gate.
- [ ] Postgres-backed tests skip cleanly when no database service is provided.
- [ ] A deliberately broken lint, type or test change fails the job (verified before merging).
