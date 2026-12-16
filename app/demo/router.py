import json
import logging
import time
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import select

from app.agent.executor import AgentExecutor, PostgresCheckpointStore
from app.agent.llm_client import build_agent_llm
from app.agent.retrieval import make_retriever
from app.db.models import AgentStep
from app.db.session import session_factory

router = APIRouter(prefix="/demo")

_INDEX = Path(__file__).with_name("index.html")
_REPORT = (
    Path(__file__).resolve().parents[2]
    / "benchmarks"
    / "results"
    / "eval_answer_bigcorpus_20261213_084231.json"
)
_LOG_TAGS = ("GATE_", "CITATION_", "ECHO_DETECTED", "LLM_RETRY", "verifier")


class AskRequest(BaseModel):
    tenant_id: str = Field(default="demo", min_length=1, max_length=128)
    question: str = Field(min_length=1)


class LogCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if any(tag in message for tag in _LOG_TAGS):
            self.lines.append(message)


@router.get("", response_class=HTMLResponse)
async def demo_page() -> HTMLResponse:
    return HTMLResponse(_INDEX.read_text(encoding="utf-8"))


@router.get("/report")
async def demo_report() -> JSONResponse:
    if not _REPORT.exists():
        raise HTTPException(404, "report not generated on this machine")
    return JSONResponse(content=_read_report())


def _read_report() -> dict[str, Any]:
    return dict(json.loads(_REPORT.read_text(encoding="utf-8")))


@router.post("/ask")
async def demo_ask(request: AskRequest) -> dict[str, Any]:
    executor = AgentExecutor(
        PostgresCheckpointStore(session_factory),
        build_agent_llm(),
        make_retriever(session_factory),
    )
    capture = LogCapture()
    loggers = [
        logging.getLogger("app.agent.executor"),
        logging.getLogger("app.agent.retrieval"),
        logging.getLogger("app.agent.steps"),
    ]
    saved_levels = [logger.level for logger in loggers]
    for logger in loggers:
        logger.addHandler(capture)
        logger.setLevel(logging.INFO)
    started = time.perf_counter()
    try:
        outcome = await executor.start(request.tenant_id, request.question)
    except httpx.TimeoutException as exc:
        raise HTTPException(504, "the LLM call timed out - try again") from exc
    finally:
        for logger, level in zip(loggers, saved_levels, strict=True):
            logger.removeHandler(capture)
            logger.setLevel(level)
        close = getattr(executor.llm, "close", None)
        if close is not None:
            await close()
    latency_ms = round((time.perf_counter() - started) * 1000, 1)

    async with session_factory() as session:
        rows = (
            (
                await session.execute(
                    select(AgentStep)
                    .where(AgentStep.run_id == outcome.run_id)
                    .order_by(AgentStep.step_index)
                )
            )
            .scalars()
            .all()
        )
    by_index = {row.step_index: row.output_json for row in rows}
    synthesis = by_index.get(3, {})
    citations = synthesis.get("citations", [])
    contexts = by_index.get(1, {}).get("contexts", [])
    evidence = by_index.get(1, {}).get("evidence", [])
    return {
        "question": request.question,
        "tenant_id": request.tenant_id,
        "run_id": str(outcome.run_id),
        "answer": synthesis.get("answer", outcome.answer),
        "found": bool(synthesis.get("found")),
        "confidence": synthesis.get("confidence", 0.0),
        "citations": list(citations) if isinstance(citations, list) else [],
        "contexts": list(contexts) if isinstance(contexts, list) else [],
        "evidence": list(evidence) if isinstance(evidence, list) else [],
        "gate_log": capture.lines
        or ["no gate or citation event was logged for this run"],
        "latency_ms": latency_ms,
        "llm_calls": outcome.total_llm_calls,
    }
