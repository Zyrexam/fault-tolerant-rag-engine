import uuid
from typing import Any

from fastapi.testclient import TestClient

from app.agent.executor import AgentOutcome
from app.api import agent as agent_api
from app.db.models import RunStatus
from app.main import app


class _FakeExecutor:
    def __init__(self, missing: uuid.UUID | None = None) -> None:
        self.missing = missing

    async def start(self, tenant_id: str, query: str) -> AgentOutcome:
        return AgentOutcome(
            uuid.uuid4(), RunStatus.COMPLETED, f"{tenant_id}:{query}", 3, 0
        )

    async def resume(self, run_id: uuid.UUID) -> AgentOutcome:
        if run_id == self.missing:
            raise LookupError(run_id)
        return AgentOutcome(run_id, RunStatus.COMPLETED, "resumed", 3, 2)


def _client(monkeypatch: Any, executor: _FakeExecutor) -> TestClient:
    monkeypatch.setattr(agent_api, "_build_executor", lambda: executor)
    return TestClient(app)


def test_run_returns_the_outcome(monkeypatch: Any) -> None:
    client = _client(monkeypatch, _FakeExecutor())

    response = client.post("/v1/agent/run", json={"tenant_id": "acme", "query": "why"})

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "COMPLETED"
    assert body["answer"] == "acme:why"
    assert body["total_llm_calls"] == 3


def test_resume_returns_the_saved_calls(monkeypatch: Any) -> None:
    run_id = uuid.uuid4()
    client = _client(monkeypatch, _FakeExecutor())

    response = client.post(f"/v1/agent/{run_id}/resume")

    assert response.status_code == 200
    assert response.json()["run_id"] == str(run_id)
    assert response.json()["saved_llm_calls"] == 2


def test_resume_unknown_run_is_404(monkeypatch: Any) -> None:
    missing = uuid.uuid4()
    client = _client(monkeypatch, _FakeExecutor(missing))

    assert client.post(f"/v1/agent/{missing}/resume").status_code == 404


def test_resume_invalid_id_is_404(monkeypatch: Any) -> None:
    client = _client(monkeypatch, _FakeExecutor())

    assert client.post("/v1/agent/not-a-uuid/resume").status_code == 404
