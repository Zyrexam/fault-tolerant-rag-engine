import logging
import os
from typing import Any

import pytest

from app.agent.llm_client import OLLAMA_BASE_URL, LLMClient, MockAgentLLM, build_agent_llm
from app.agent.steps import synthesize_answer
from app.config import Settings

CONTEXTS = [
    "Transient failures retry with backoff 1, 2, 4 seconds before the job is "
    "sent to the dead letter queue.",
    "Documents are ingested through Kafka, then the worker parses, chunks and "
    "embeds them into Postgres with pgvector.",
]


def _settings(**overrides: Any) -> Settings:
    return Settings(_env_file=None, **overrides)


def test_mock_runs_only_when_explicitly_requested() -> None:
    assert isinstance(build_agent_llm(_settings(agent_llm="mock")), MockAgentLLM)


def test_a_missing_model_is_a_configuration_error() -> None:
    with pytest.raises(RuntimeError, match="AGENT_LLM_MODEL"):
        build_agent_llm(_settings(agent_llm="", agent_llm_model=""))


async def test_a_configured_endpoint_builds_a_real_client() -> None:
    client = build_agent_llm(
        _settings(
            agent_llm_model="qwen2.5:0.5b",
            agent_llm_base_url="http://example:1234/v1",
        )
    )

    assert isinstance(client, LLMClient)
    assert client.base_url == "http://example:1234/v1"
    assert client.model == "qwen2.5:0.5b"
    assert client.timeout == 120.0
    await client.close()


async def test_the_default_endpoint_is_local_ollama() -> None:
    client = build_agent_llm(_settings(agent_llm_model="qwen2.5:0.5b"))

    assert isinstance(client, LLMClient)
    assert client.base_url == "http://127.0.0.1:11434/v1"
    await client.close()


@pytest.mark.requires_ollama
async def test_real_ollama_answer_goes_through_the_citation_check(
    caplog: pytest.LogCaptureFixture,
) -> None:
    model = os.environ.get("AGENT_LLM_MODEL", "qwen2.5:1.5b")
    async with LLMClient(OLLAMA_BASE_URL, model) as llm:
        with caplog.at_level(logging.INFO):
            result = await synthesize_answer(
                llm, "What retry backoff does the worker use?", CONTEXTS, "OK"
            )

    assert result.answer
    assert "Question:" not in result.answer
    assert "Context:" not in result.answer
    assert f"LLM_REQUEST model={model}" in caplog.text
    assert any(
        tag in caplog.text
        for tag in ("CITATION_CHECK", "CITATION_NOT_GROUNDED", "CITATION_REFUSAL")
    )
    for citation in result.citations:
        assert 1 <= citation <= len(CONTEXTS)
