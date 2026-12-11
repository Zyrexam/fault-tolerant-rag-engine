import uuid

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.agent.executor import AgentExecutor, AgentOutcome, PostgresCheckpointStore
from app.agent.llm_client import AgentLLM, LLMClient, MockAgentLLM
from app.agent.retrieval import make_retriever
from app.config import settings
from app.db.models import RunStatus
from app.db.session import session_factory

router = APIRouter(prefix="/v1/agent")


class AgentRunRequest(BaseModel):
    tenant_id: str = Field(min_length=1, max_length=128)
    query: str = Field(min_length=1)


class AgentRunResponse(BaseModel):
    run_id: str
    status: RunStatus
    answer: str | None
    total_llm_calls: int
    saved_llm_calls: int


def _build_llm() -> AgentLLM:
    if settings.agent_llm_base_url and settings.agent_llm_model:
        return LLMClient(
            settings.agent_llm_base_url,
            settings.agent_llm_model,
            settings.agent_llm_api_key,
        )
    return MockAgentLLM()


def _build_executor() -> AgentExecutor:
    return AgentExecutor(
        PostgresCheckpointStore(session_factory),
        _build_llm(),
        make_retriever(session_factory),
    )


def _to_response(outcome: AgentOutcome) -> AgentRunResponse:
    return AgentRunResponse(
        run_id=str(outcome.run_id),
        status=outcome.status,
        answer=outcome.answer,
        total_llm_calls=outcome.total_llm_calls,
        saved_llm_calls=outcome.saved_llm_calls,
    )


@router.post("/run")
async def run_agent(request: AgentRunRequest) -> AgentRunResponse:
    executor = _build_executor()
    return _to_response(await executor.start(request.tenant_id, request.query))


@router.post("/{run_id}/resume")
async def resume_agent(run_id: str) -> AgentRunResponse:
    try:
        parsed = uuid.UUID(run_id)
    except ValueError as exc:
        raise HTTPException(404, "run not found") from exc
    executor = _build_executor()
    try:
        outcome = await executor.resume(parsed)
    except LookupError as exc:
        raise HTTPException(404, "run not found") from exc
    return _to_response(outcome)
