"""RAGAS-style answer evaluation over the real stack, without the ragas library.

Runs the real agent pipeline (real Ollama LLM, real Postgres/pgvector retrieval
and reranking) over IN-docs, NOT-in-docs and tricky questions, then reports
faithfulness, answer relevancy, context precision and the hallucination rate,
and recalibrates the retrieval confidence thresholds from the measured scores.

Usage:
    python benchmarks/eval_answer.py [--model qwen2.5:1.5b]
"""

import argparse
import asyncio
import json
import math
import re
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from app.agent.executor import AgentExecutor, PostgresCheckpointStore
from app.agent.llm_client import OLLAMA_BASE_URL, LLMClient
from app.agent.retrieval import make_retriever
from app.agent.steps import is_refusal
from app.config import settings
from app.db.models import AgentStep
from app.retrieval.hybrid import retrieve_hybrid
from app.retrieval.reranker import rerank
from app.worker.embedder import embed_query
from eval_retrieval import GOLD, _load_corpus, _make_engine, _store

ROOT = Path(__file__).resolve().parent.parent
REPORTS_DIR = ROOT / "reports"
TENANT = "bench"
TOP_K = 5
DECLINED = {"Not found in docs", "Not grounded in retrieved context"}

_TOKEN = re.compile(r"[a-z0-9]+")
_CITATION_MARKER = re.compile(r"\[\d+\]")
_STOPWORDS = frozenset(
    "a an and are as at be by can could did do does for from had has have how i if in "
    "is it its may might more most must no not of on or our should so some than that "
    "the their them then there these they this those to under up very was we were what "
    "when where which while who will with would you your".split()
)

IN_DOCS = [
    "dlq-topic",
    "retry-backoff",
    "dedup-response",
    "chunk-size",
    "timeout-code",
    "rrf-k",
    "raw-storage",
    "escalate-sku",
    "refund-window",
    "team-price",
]

NOT_IN_DOCS = [
    "What is the CEO's favorite color?",
    "Who won the 1998 World Cup?",
    "What is the capital of France?",
    "How do I bake sourdough bread?",
    "What is the price of a Tesla Model 3?",
    "What is the airspeed velocity of an unladen swallow?",
    "Who wrote Pride and Prejudice?",
    "What is the boiling point of mercury?",
    "How tall is Mount Everest?",
    "What is the best pizza topping?",
]

TRICKY = [
    "What is the Kafka partition count for the ingest topic?",
    "Which GPU does the embedding model run on?",
    "What is the retention policy for agent step checkpoints?",
    "How much does the Enterprise plan cost?",
    "What is the database password used by the API?",
]


def _tokens(text: str) -> set[str]:
    return {token for token in _TOKEN.findall(text.lower()) if token not in _STOPWORDS}


def _containment(answer: str, chunk: str) -> float:
    answer_tokens = _tokens(answer)
    if not answer_tokens:
        return 0.0
    return len(answer_tokens & _tokens(chunk)) / len(answer_tokens)


def _is_bare(answer: str) -> bool:
    return not _tokens(_CITATION_MARKER.sub("", answer))


def _relevancy(question: str, answer: str) -> float:
    question_tokens = _tokens(question)
    if not question_tokens:
        return 0.0
    return len(question_tokens & _tokens(answer)) / len(question_tokens)


def _support(answer: str, contexts: list[str]) -> float:
    if not contexts:
        return 0.0
    return max(_containment(answer, context) for context in contexts)


def _distribution(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)
    if not ordered:
        return {"min": 0.0, "p25": 0.0, "median": 0.0, "p75": 0.0, "max": 0.0}
    return {
        "min": ordered[0],
        "p25": ordered[len(ordered) // 4],
        "median": ordered[len(ordered) // 2],
        "p75": ordered[3 * len(ordered) // 4],
        "max": ordered[-1],
    }


def _calibrate(in_scores: list[float], out_scores: list[float]) -> tuple[float, float]:
    """Midpoint of the gap between the worst IN score and the best NOT score."""
    if not in_scores or not out_scores:
        return 0.0, 0.0
    low, high = max(out_scores), min(in_scores)
    if low >= high:
        return high, high
    return low, (low + high) / 2


async def _retrieve_scores(factory: async_sessionmaker[Any], question: str) -> list[Any]:
    async with factory() as session:
        embedding = await asyncio.to_thread(embed_query, question)
        fused = await retrieve_hybrid(session, embedding, question, tenant_id=TENANT)
        return await rerank(question, fused, top_k=TOP_K)


async def _answer(
    engine: AsyncEngine, llm: LLMClient, question: str
) -> tuple[dict[str, Any], list[str], dict[str, Any]]:
    factory = async_sessionmaker(engine, expire_on_commit=False)
    executor = AgentExecutor(
        PostgresCheckpointStore(factory), llm, make_retriever(factory)
    )
    outcome = await executor.start(TENANT, question)
    async with factory() as session:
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
    return (
        by_index.get(3, {}),
        list(by_index.get(1, {}).get("contexts", [])),
        {"run_id": str(outcome.run_id), "llm_calls": outcome.total_llm_calls},
    )


async def _evaluate(model: str) -> dict[str, Any]:
    corpus = _load_corpus()
    engine, admin, name = await _make_engine()
    llm = LLMClient(OLLAMA_BASE_URL, model)
    rows: list[dict[str, Any]] = []
    try:
        chunk_count = await _store(engine, corpus)
        factory = async_sessionmaker(engine, expire_on_commit=False)
        gold = {case["id"]: case for case in GOLD}
        cases: list[tuple[str, str, list[str]]] = [
            ("IN", gold[case_id]["question"], gold[case_id]["markers"]) for case_id in IN_DOCS
        ]
        cases += [("NOT", question, []) for question in NOT_IN_DOCS]
        cases += [("TRICKY", question, []) for question in TRICKY]

        for number, (kind, question, markers) in enumerate(cases, start=1):
            print(f"[{number}/{len(cases)}] {kind}: {question}")
            ranked = await _retrieve_scores(factory, question)
            synthesis, contexts, run = await _answer(engine, llm, question)
            answer = synthesis.get("answer", "")
            found = bool(synthesis.get("found"))
            citations = list(synthesis.get("citations", []))
            top = ranked[0] if ranked else None
            precision: bool | None = None
            if kind == "IN" and ranked:
                precision = any(marker in ranked[0]["content"] for marker in markers)
            support = _support(answer, contexts)
            declined = answer in DECLINED or is_refusal(answer)
            # A bare citation is an empty answer, not a faithful one.
            bare = found and _is_bare(answer)
            rows.append(
                {
                    "kind": kind,
                    "question": question,
                    "top_vector": top["vector_score"] if top else 0.0,
                    "top_rerank": top["rerank_score"] if top else 0.0,
                    "found": found,
                    "confidence": synthesis.get("confidence", 0.0),
                    "citations": citations,
                    "answer": answer,
                    "bare": bare,
                    "hallucinated": kind == "NOT" and found,
                    "faithful": False if bare else (declined or support >= 0.35),
                    "review": bare or (found and 0.35 <= support < 0.6),
                    "relevancy": 0.0 if bare else _relevancy(question, answer),
                    "context_precision": precision,
                    **run,
                }
            )
    finally:
        await llm.close()
        await engine.dispose()
        async with admin.connect() as connection:
            from sqlalchemy import text

            await connection.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        await admin.dispose()

    in_rows = [row for row in rows if row["kind"] == "IN"]
    not_rows = [row for row in rows if row["kind"] == "NOT"]
    hallucinated = sum(1 for row in rows if row["hallucinated"])
    metrics = {
        "questions": len(rows),
        "faithfulness": round(sum(row["faithful"] for row in rows) / len(rows), 4),
        "answer_relevancy": round(sum(row["relevancy"] for row in rows) / len(rows), 4),
        "context_precision": round(
            sum(1 for row in in_rows if row["context_precision"]) / len(in_rows), 4
        ),
        "hallucination_rate": round(hallucinated / len(not_rows), 4),
    }
    return {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "model": model,
        "embed_model": settings.embed_model,
        "rerank_model": settings.rerank_model,
        "corpus": {"documents": len(corpus), "chunks": chunk_count},
        "metrics": metrics,
        "rows": rows,
        "calibration": {
            "vector": {
                "in": _distribution([row["top_vector"] for row in in_rows]),
                "not": _distribution([row["top_vector"] for row in not_rows]),
            },
            "rerank": {
                "in": _distribution([row["top_rerank"] for row in in_rows]),
                "not": _distribution([row["top_rerank"] for row in not_rows]),
            },
        },
    }


def _print_report(report: dict[str, Any]) -> None:
    rows = report["rows"]
    print()
    print(f"model: {report['model']}  chunks: {report['corpus']['chunks']}")
    print(
        f"{'kind':<7}{'top_rr':>8}{'top_vec':>8}{'found':>7}{'cites':>7}"
        f"{'faith':>7}{'rev':>6}{'rel':>6}{'ctxP':>6}  answer"
    )
    for row in rows:
        precision = (
            "-"
            if row["context_precision"] is None
            else ("Y" if row["context_precision"] else "N")
        )
        review = "!" if row["review"] else " "
        answer = " ".join(row["answer"].split())[:70]
        print(
            f"{row['kind']:<7}{row['top_rerank']:>8.2f}{row['top_vector']:>8.3f}"
            f"{str(row['found']):>7}{str(row['citations']):>7}"
            f"{('Y' if row['faithful'] else 'N'):>7}{review:>1}{row['relevancy']:>6.2f}"
            f"{precision:>6}  {answer}"
        )
    print()
    for name, value in report["metrics"].items():
        print(f"{name:<20}{value}")
    print()
    calibration = report["calibration"]
    for metric in ("vector", "rerank"):
        for kind in ("in", "not"):
            stats = calibration[metric][kind]
            print(
                f"{metric:<7}{kind:<4} min={stats['min']:.3f} p25={stats['p25']:.3f} "
                f"median={stats['median']:.3f} p75={stats['p75']:.3f} max={stats['max']:.3f}"
            )
        in_scores = [
            row[f"top_{metric}"] for row in rows if row["kind"] == "IN"
        ]
        # Tricky questions are near-domain, so they cannot be separated by
        # similarity thresholds; calibrate on the clearly out-of-domain set only.
        out_scores = [
            row[f"top_{metric}"] for row in rows if row["kind"] == "NOT"
        ]
        worst_not, proposal = _calibrate(in_scores, out_scores)
        current = (
            settings.min_vector_score
            if metric == "vector"
            else settings.min_rerank_score
        )
        print(
            f"  worst IN={min(in_scores):.3f} best NOT={worst_not:.3f} "
            f"current={current} proposed={proposal:.3f}"
        )
        print()


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default="qwen2.5:1.5b")
    args = parser.parse_args()

    report = await _evaluate(args.model)
    _print_report(report)
    REPORTS_DIR.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    path = REPORTS_DIR / f"eval_answer_{stamp}.json"
    path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(f"report: {path.relative_to(ROOT)}")


if __name__ == "__main__":
    asyncio.run(main())
