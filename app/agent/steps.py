import re
from collections.abc import Sequence

from app.agent.llm_client import AgentLLM

MAX_SUB_QUERIES = 3
_LIST_PREFIX = re.compile(r"^\s*(?:[-*]|\d+[.)])\s+")
_CITATION = re.compile(r"\[(\d+)\]")

_DECOMPOSE_SYSTEM = (
    "You decompose a question into at most 3 independent sub-queries that a "
    "retrieval engine can answer separately. Reply with one sub-query per line."
)
_VERIFY_SYSTEM = (
    "You check retrieved context against the question. Reply with a short "
    "verdict: contradictions found, or missing citations, or OK."
)
_SYNTHESIZE_SYSTEM = (
    "You answer the question using only the provided context. Cite sources as "
    "[n]. Copy exact numbers, codes and names from the context verbatim. If the "
    "context does not contain the answer, say you do not know."
)


def _parse_lines(raw: str) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for line in raw.splitlines():
        cleaned = _LIST_PREFIX.sub("", line).strip()
        key = cleaned.lower()
        if cleaned and key not in seen:
            seen.add(key)
            out.append(cleaned)
    return out


def _context_block(contexts: Sequence[str]) -> str:
    return "\n\n".join(f"[{index}] {text}" for index, text in enumerate(contexts, start=1))


async def decompose_query(llm: AgentLLM, query: str) -> list[str]:
    raw = await llm.complete(
        [
            {"role": "system", "content": _DECOMPOSE_SYSTEM},
            {"role": "user", "content": f"Question: {query}"},
        ]
    )
    return _parse_lines(raw)[:MAX_SUB_QUERIES] or [query]


async def verify_facts(llm: AgentLLM, query: str, contexts: Sequence[str]) -> str:
    raw = await llm.complete(
        [
            {"role": "system", "content": _VERIFY_SYSTEM},
            {
                "role": "user",
                "content": f"Question: {query}\n\nContext:\n{_context_block(contexts)}",
            },
        ]
    )
    return raw.strip()


def _sanitize_citations(text: str, context_count: int) -> str:
    kept = _CITATION.sub(
        lambda match: match.group(0)
        if 1 <= int(match.group(1)) <= context_count
        else "",
        text,
    )
    return re.sub(r"[ \t]{2,}", " ", kept).strip()


async def synthesize_answer(
    llm: AgentLLM, query: str, contexts: Sequence[str], verification: str
) -> str:
    raw = await llm.complete(
        [
            {"role": "system", "content": _SYNTHESIZE_SYSTEM},
            {
                "role": "user",
                "content": (
                    f"Question: {query}\n\nVerification: {verification}\n\n"
                    f"Context:\n{_context_block(contexts)}"
                ),
            },
        ]
    )
    return _sanitize_citations(raw.strip(), len(contexts))
