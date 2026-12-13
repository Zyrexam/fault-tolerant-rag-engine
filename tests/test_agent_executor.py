import uuid
from dataclasses import replace
from typing import Any

import pytest

from app.agent.executor import (
    AgentExecutor,
    PostgresCheckpointStore,
    RunLocked,
    RunProgress,
    RunRecord,
    StepRecord,
    _verify_code_answer,
)
from app.agent.llm_client import AgentLLM
from app.agent.retrieval import RetrieveFn, multi_query_rrf
from app.agent.steps import _parse_lines
from app.db.models import RunStatus, StepStatus
from app.retrieval.hybrid import RetrievalResult


class ScriptedLLM(AgentLLM):
    def __init__(self, responses: list[str]) -> None:
        self._responses = list(responses)
        self.calls: list[list[dict[str, Any]]] = []

    async def complete(self, messages: list[dict[str, Any]]) -> str:
        self.calls.append(messages)
        if not self._responses:
            raise AssertionError("unexpected LLM call")
        return self._responses.pop(0)


class MemoryStore:
    def __init__(self) -> None:
        self.runs: dict[uuid.UUID, RunRecord] = {}
        self.steps: dict[tuple[uuid.UUID, int], StepRecord] = {}
        self.failed_steps: set[tuple[uuid.UUID, int]] = set()
        self.locked: set[uuid.UUID] = set()

    async def lock_run(self, run_id: uuid.UUID) -> None:
        if run_id in self.locked:
            raise RunLocked(run_id)
        self.locked.add(run_id)

    async def unlock_run(self, run_id: uuid.UUID) -> None:
        self.locked.discard(run_id)

    async def create_run(self, tenant_id: str, query: str) -> uuid.UUID:
        run_id = uuid.uuid4()
        self.runs[run_id] = RunRecord(
            run_id, tenant_id, query, RunStatus.RUNNING, None, 0, 0
        )
        return run_id

    async def get_run(self, run_id: uuid.UUID) -> RunRecord | None:
        return self.runs.get(run_id)

    async def get_completed_step(
        self, run_id: uuid.UUID, step_index: int
    ) -> StepRecord | None:
        return self.steps.get((run_id, step_index))

    async def save_step(
        self,
        run_id: uuid.UUID,
        step_index: int,
        step_name: str,
        input_json: dict[str, Any],
        output_json: dict[str, Any],
        status: StepStatus,
        duration_ms: float,
        progress: RunProgress,
    ) -> None:
        if status == StepStatus.COMPLETED:
            self.steps[(run_id, step_index)] = StepRecord(step_index, output_json)
        else:
            self.failed_steps.add((run_id, step_index))
        await self.update_run(run_id, progress)

    async def update_run(self, run_id: uuid.UUID, progress: RunProgress) -> None:
        self.runs[run_id] = replace(
            self.runs[run_id],
            status=progress.status,
            final_answer=progress.final_answer,
            total_llm_calls=progress.total_llm_calls,
            saved_llm_calls=progress.saved_llm_calls,
        )


def make_retrieve(calls: list[tuple[str, str]]) -> RetrieveFn:
    async def retrieve(tenant_id: str, query: str) -> list[RetrievalResult]:
        calls.append((tenant_id, query))
        return [
            RetrievalResult(
                content="shared",
                vector_score=0.9,
                bm25_score=0.5,
                rrf_score=0.03,
                rerank_score=0.9,
            ),
            RetrievalResult(
                content=f"{query}:a",
                vector_score=0.8,
                bm25_score=0.0,
                rrf_score=0.02,
                rerank_score=0.5,
            ),
            RetrievalResult(
                content=f"{query}:b",
                vector_score=0.7,
                bm25_score=0.0,
                rrf_score=0.01,
                rerank_score=0.2,
            ),
        ]

    return retrieve


async def test_run_completes_all_steps_and_counts_calls() -> None:
    store = MemoryStore()
    llm = ScriptedLLM(["sub one\nsub two", "OK", "shared [1]"])
    retrieve_calls: list[tuple[str, str]] = []
    executor = AgentExecutor(store, llm, make_retrieve(retrieve_calls))

    outcome = await executor.start("acme", "how does the kafka dlq work?")

    assert outcome.status == RunStatus.COMPLETED
    assert outcome.answer == "shared [1]"
    assert outcome.total_llm_calls == 3
    assert outcome.saved_llm_calls == 0
    assert len(llm.calls) == 3
    assert retrieve_calls == [("acme", "sub one"), ("acme", "sub two")]
    assert sorted(store.steps) == [(outcome.run_id, index) for index in range(4)]


async def test_failed_run_resumes_without_replaying_completed_steps() -> None:
    store = MemoryStore()
    llm = ScriptedLLM(["sub one\nsub two", "OK", "shared [1]"])
    retrieve_calls: list[tuple[str, str]] = []
    executor = AgentExecutor(
        store, llm, make_retrieve(retrieve_calls), fail_at_step=2
    )

    with pytest.raises(RuntimeError, match="injected failure"):
        await executor.start("acme", "q")

    run_id = next(iter(store.runs))
    assert store.runs[run_id].status == RunStatus.FAILED
    assert (run_id, 2) in store.failed_steps
    assert len(llm.calls) == 1

    executor.fail_at_step = None
    outcome = await executor.resume(run_id)

    assert outcome.status == RunStatus.COMPLETED
    assert outcome.answer == "shared [1]"
    assert outcome.total_llm_calls == 3
    assert outcome.saved_llm_calls == 2
    assert len(llm.calls) == 3
    assert len(retrieve_calls) == 2


async def test_repeated_resumes_do_not_inflate_saved_calls() -> None:
    store = MemoryStore()
    llm = ScriptedLLM(["sub one", "OK", "shared [1]"])
    executor = AgentExecutor(store, llm, make_retrieve([]), fail_at_step=2)

    with pytest.raises(RuntimeError):
        await executor.start("acme", "q")
    run_id = next(iter(store.runs))

    executor.fail_at_step = 3
    with pytest.raises(RuntimeError):
        await executor.resume(run_id)

    executor.fail_at_step = None
    outcome = await executor.resume(run_id)

    assert outcome.status == RunStatus.COMPLETED
    assert outcome.total_llm_calls == 3
    assert outcome.saved_llm_calls == 3
    assert store.runs[run_id].saved_llm_calls == 3


async def test_resume_completed_run_makes_no_new_calls() -> None:
    store = MemoryStore()
    llm = ScriptedLLM(["sub one", "OK", "shared [1]"])
    executor = AgentExecutor(store, llm, make_retrieve([]))

    first = await executor.start("acme", "q")
    calls_after_run = len(llm.calls)
    again = await executor.resume(first.run_id)

    assert again == first
    assert len(llm.calls) == calls_after_run


async def test_resume_unknown_run_raises() -> None:
    executor = AgentExecutor(MemoryStore(), ScriptedLLM([]), make_retrieve([]))

    with pytest.raises(LookupError):
        await executor.resume(uuid.uuid4())


class _StoreSession:
    def __init__(self) -> None:
        self.statements: list[Any] = []
        self.commits = 0

    async def execute(self, statement: Any) -> None:
        self.statements.append(statement)

    async def commit(self) -> None:
        self.commits += 1


class _StoreSessionContext:
    def __init__(self, session: _StoreSession) -> None:
        self._session = session

    async def __aenter__(self) -> _StoreSession:
        return self._session

    async def __aexit__(self, *exc: object) -> None:
        return None


async def test_postgres_store_saves_step_and_run_in_one_transaction() -> None:
    session = _StoreSession()
    store = PostgresCheckpointStore(lambda: _StoreSessionContext(session))  # type: ignore[arg-type]

    await store.save_step(
        uuid.uuid4(),
        0,
        "decompose_query",
        {"query": "q"},
        {"sub_queries": ["a"]},
        StepStatus.COMPLETED,
        1.0,
        RunProgress(RunStatus.RUNNING, None, 1, 0),
    )

    assert len(session.statements) == 2
    assert session.commits == 1


async def test_out_of_range_citations_are_not_stored() -> None:
    store = MemoryStore()
    llm = ScriptedLLM(["sub one", "OK", "The answer is [99].", "The answer is [99]."])
    executor = AgentExecutor(store, llm, make_retrieve([]))

    outcome = await executor.start("acme", "q")

    assert outcome.answer == "Not grounded in retrieved context"
    assert len(llm.calls) == 4  # one retry, never a second
    synthesis = store.steps[(outcome.run_id, 3)].output
    assert synthesis["found"] is False
    assert synthesis["confidence"] == 0.0


def test_the_code_verifier_picks_the_timeout_code() -> None:
    contexts = [
        "1. ERR_504_TIMEOUT is the timeout code: the upstream gateway did not answer.",
        "Escalation code ESC-911 reaches the platform lead.",
    ]

    result = _verify_code_answer("Which timeout code sends a document to the DLQ?", contexts)

    assert result is not None
    assert result["answer"] == "[1] ERR_504_TIMEOUT"
    assert result["citations"] == [1]


def test_the_code_verifier_picks_the_escalation_code() -> None:
    contexts = [
        "1. ERR_504_TIMEOUT is the timeout code.",
        "Escalation code ESC-911 reaches the platform lead.",
    ]

    result = _verify_code_answer("Which escalation code reaches the platform lead?", contexts)

    assert result is not None
    assert result["answer"] == "[2] ESC-911"


def test_the_code_verifier_falls_back_when_ambiguous() -> None:
    contexts = ["ERR_504_TIMEOUT on gateway errors.", "ESC-911 reaches the platform lead."]

    assert _verify_code_answer("Which code should I use?", contexts) is None


def test_the_code_verifier_ignores_non_code_questions() -> None:
    result = _verify_code_answer("What retry backoff does the worker use?", ["ERR_504_TIMEOUT"])

    assert result is None


def test_multi_query_rrf_boosts_documents_in_several_lists() -> None:
    fused = multi_query_rrf([["a", "b"], ["b", "c"]], rrf_k=60, top_k=3)

    assert fused[0] == "b"
    assert set(fused) == {"a", "b", "c"}


def test_multi_query_rrf_limits_and_validates() -> None:
    assert len(multi_query_rrf([["a", "b", "c"]], top_k=2)) == 2
    with pytest.raises(ValueError):
        multi_query_rrf([], rrf_k=0)
    with pytest.raises(ValueError):
        multi_query_rrf([], top_k=0)


def test_sub_query_parser_keeps_leading_numbers() -> None:
    assert _parse_lines("1. sub one\n- sub two\n2024 revenue?") == [
        "sub one",
        "sub two",
        "2024 revenue?",
    ]
