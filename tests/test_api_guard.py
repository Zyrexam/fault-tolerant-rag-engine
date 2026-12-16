from typing import Any

from fastapi.testclient import TestClient

from app.config import settings
from app.main import app

MEGABYTE = 1024 * 1024


def test_api_key_is_enforced_when_configured(monkeypatch: Any) -> None:
    monkeypatch.setattr(settings, "api_key", "secret")
    client = TestClient(app)

    assert client.get("/healthz").status_code == 200
    assert client.post("/v1/search", json={}).status_code == 401
    assert (
        client.post("/v1/search", json={}, headers={"X-API-Key": "wrong"}).status_code == 401
    )
    assert (
        client.post("/v1/search", json={}, headers={"X-API-Key": "secret"}).status_code == 422
    )


def test_only_the_demo_page_is_open_when_an_api_key_is_set(monkeypatch: Any) -> None:
    monkeypatch.setattr(settings, "api_key", "secret")
    client = TestClient(app)

    assert client.get("/demo").status_code == 200
    assert client.post("/demo/ask", json={"question": "why"}).status_code == 401
    assert client.get("/demo/report").status_code == 401
    assert client.post("/v1/search", json={}).status_code == 401
    assert client.get("/demo/report", headers={"X-API-Key": "secret"}).status_code == 200


def test_upload_over_the_body_limit_is_rejected() -> None:
    client = TestClient(app)

    response = client.post(
        "/v1/documents",
        data={"tenant_id": "acme"},
        files={"file": ("big.txt", b"x" * (10 * MEGABYTE + 1), "text/plain")},
    )

    assert response.status_code == 413
    assert "10 MB" in response.json()["detail"]
