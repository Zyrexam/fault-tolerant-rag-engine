from fastapi.testclient import TestClient

from app.main import app


def test_demo_page_serves_the_ui() -> None:
    response = TestClient(app).get("/demo")

    assert response.status_code == 200
    assert "Fault-tolerant RAG demo" in response.text
    assert "1. Query" in response.text
    assert "3. Evidence - retrieved chunks" in response.text
    assert "5. Corpus - what it can answer from" in response.text
    assert "eval_answer_bigcorpus_20261213_084231.json" in response.text
    assert "117 passed" not in response.text
    assert "function loadEval" in response.text
    assert "function apiHeaders" in response.text
    assert "Example evidence" in response.text
    assert "Verifier: example" in response.text
    assert "data-preset" in response.text
