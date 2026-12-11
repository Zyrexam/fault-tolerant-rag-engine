from fastapi.testclient import TestClient

from app.main import app


def test_metrics_endpoint_exposes_the_registered_counters() -> None:
    response = TestClient(app).get("/metrics")

    assert response.status_code == 200
    assert "rag_uploads_total" in response.text
    assert "rag_worker_messages_total" in response.text
    assert "rag_agent_steps_total" in response.text
