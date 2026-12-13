import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from difflib import SequenceMatcher
from typing import Any

from app.agent.llm_client import AgentLLM

logger = logging.getLogger(__name__)

MAX_SUB_QUERIES = 3
CITATION_SIMILARITY_THRESHOLD = 0.35
ECHO_SIMILARITY_THRESHOLD = 0.85
_INVALID_CITATION_PENALTY = 0.3
_SEMANTIC_MISMATCH_PENALTY = 0.2

_LIST_PREFIX = re.compile(r"^\s*(?:[-*]|\d+[.)])\s+")
_CITATION = re.compile(r"\[(\d+)\]")
_LITERAL_CITATION = re.compile(r"\[([A-Za-z_][A-Za-z0-9_]*)\](?!\()")
_SENTENCE_SEPARATOR = re.compile(r"((?<=[.!?])\s+|\n+)")
_TOKEN = re.compile(r"[a-z0-9]+")
_STOPWORD_TEXT = (
    "a an and are as at be been being but by can could did do does for from had has have "
    "he her his how i if in into is it its may might more most must no not of on or our "
    "out she should so some such than that the their them then there these they this "
    "those through to under up very was we were what when where which while who will "
    "with would you your"
)
_STOPWORDS = frozenset(_STOPWORD_TEXT.split())
_REFUSAL = re.compile(
    r"\b(i (do not|don't) know|not enough (context|information)|no information|"
    r"cannot answer|can't answer|unable to answer|not found|not in (the )?context|"
    r"insufficient context)\b"
)
_ECHO_REQUEST = re.compile(r"\b(quote|show)\b", re.IGNORECASE)

_DECOMPOSE_SYSTEM = (
    "You decompose a question into at most 3 independent sub-queries that a "
    "retrieval engine can answer separately. Reply with one sub-query per line."
)
_VERIFY_SYSTEM = (
    "You check retrieved context against the question. Reply with a short "
    "verdict: contradictions found, or missing citations, or OK."
)
_SYNTHESIZE_SYSTEM = (
    "You answer the question using only the provided context and copy exact "
    "numbers, codes and names from it verbatim. If the context does not contain "
    "the answer, say you do not know. Answer in at most two sentences and never "
    "repeat the context text. You MUST cite using numbers only, like [1] or [2]. "
    "NEVER write [n] or [x] or [source]. Example: The worker uses backoff 1, 2, 4 "
    "seconds [1]. If you write [n], your answer will be discarded."
)
_RETRY_CITATION = (
    "Your previous answer used [n]. Rewrite the SAME answer but replace [n] with "
    "the correct number [1] or [2] from the context."
)
_RETRY_NO_CITATION = (
    "Your previous answer had no citations. Rewrite SAME answer but add correct "
    "[1] or [2] citation from context."
)
_RETRY_BARE = "Answer with a full sentence, not just a citation."
_RETRY_ECHO = (
    "Your previous answer copied the context verbatim. Answer the question in "
    "your own words, in at most two sentences, with a [1] or [2] citation."
)


@dataclass(frozen=True)
class SynthesisResult:
    answer: str
    confidence: float
    found: bool
    citations: tuple[int, ...]
    literal_stripped: bool
    bare_rejected: bool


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


def _content_tokens(text: str) -> set[str]:
    return {token for token in _TOKEN.findall(text.lower()) if token not in _STOPWORDS}


def citation_overlap(
    sentence: str, chunk: str, question_numbers: frozenset[str] = frozenset()
) -> float:
    """Token overlap damped by the share of answer numbers found in the chunk.

    score = token overlap x numeric fraction

    The numeric fraction is the share of the claim's numbers that occur in the
    chunk. Numbers that also occur in the question are paraphrase, not evidence
    ("32-question benchmark"), so they are removed first; with no answer
    numbers left the fraction is 1.0 and does not damp anything. A missing
    answer number lowers the score instead of zeroing it, so one query-derived
    number cannot veto an otherwise supported claim.
    """
    sentence_tokens = _content_tokens(sentence)
    if not sentence_tokens:
        return 1.0
    chunk_tokens = _content_tokens(chunk)
    numbers = {
        token for token in sentence_tokens if token.isdigit()
    } - question_numbers
    fraction = len(numbers & chunk_tokens) / len(numbers) if numbers else 1.0
    return len(sentence_tokens & chunk_tokens) / len(sentence_tokens) * fraction


def _penalize(confidence: float, amount: float) -> float:
    return max(0.0, round(confidence - amount, 3))


def is_refusal(text: str) -> bool:
    return not text.strip() or bool(_REFUSAL.search(text.lower()))


def _echo_match(query: str, answer: str, contexts: Sequence[str]) -> tuple[int, float] | None:
    if _ECHO_REQUEST.search(query):
        return None
    normalized = " ".join(answer.lower().split())
    if not normalized:
        return None
    index, ratio = 0, 0.0
    for position, context in enumerate(contexts, start=1):
        candidate = SequenceMatcher(None, normalized, " ".join(context.lower().split())).ratio()
        if candidate > ratio:
            index, ratio = position, candidate
    return (index, ratio) if ratio > ECHO_SIMILARITY_THRESHOLD else None


def check_citations(
    text: str, contexts: Sequence[str], question: str = ""
) -> SynthesisResult:
    confidence = 1.0
    kept: list[int] = []
    stripped = 0
    literal_stripped = False
    bare_rejected = False
    question_numbers = frozenset(
        token for token in _content_tokens(question) if token.isdigit()
    )

    for literal in _LITERAL_CITATION.finditer(text):
        logger.warning("CITATION_INVALID_LITERAL citation=%s", literal.group(0))
        confidence = _penalize(confidence, _INVALID_CITATION_PENALTY)
        stripped += 1
        literal_stripped = True
    text = _LITERAL_CITATION.sub("", text)
    had_citation = _CITATION.search(text) is not None

    def _validate(match: re.Match[str], claim: str, kept_here: set[int]) -> str:
        nonlocal confidence, stripped, bare_rejected
        index = int(match.group(1))
        # A citation with no content word behind it supports nothing: "[3]" is
        # not an answer, and an empty claim would otherwise match every chunk.
        if not _content_tokens(claim):
            logger.warning("BARE_CITATION_REJECTED citation=%s", match.group(0))
            confidence = _penalize(confidence, _INVALID_CITATION_PENALTY)
            stripped += 1
            bare_rejected = True
            return ""
        if not 1 <= index <= len(contexts):
            logger.warning(
                "CITATION_OUT_OF_RANGE citation=%s context_count=%d",
                match.group(0),
                len(contexts),
            )
            confidence = _penalize(confidence, _INVALID_CITATION_PENALTY)
            stripped += 1
            return ""
        score = citation_overlap(claim, contexts[index - 1], question_numbers)
        if score >= CITATION_SIMILARITY_THRESHOLD:
            logger.info("CITATION_KEPT citation=%s score=%.3f", match.group(0), score)
            kept.append(index)
            kept_here.add(index)
            return match.group(0)
        best_index, best_score = 0, 0.0
        for position, context in enumerate(contexts, start=1):
            candidate = citation_overlap(claim, context, question_numbers)
            if candidate > best_score:
                best_index, best_score = position, candidate
        if (
            best_index
            and best_score >= CITATION_SIMILARITY_THRESHOLD
            and best_index not in kept_here
        ):
            logger.warning(
                "CITATION_REMAPPED citation=%s -> [%d] score=%.3f",
                match.group(0),
                best_index,
                best_score,
            )
            kept.append(best_index)
            kept_here.add(best_index)
            return f"[{best_index}]"
        logger.warning(
            "CITATION_SEMANTIC_MISMATCH citation=%s score=%.3f", match.group(0), score
        )
        confidence = _penalize(confidence, _SEMANTIC_MISMATCH_PENALTY)
        stripped += 1
        return ""

    parts = _SENTENCE_SEPARATOR.split(text)
    previous = ""
    for position in range(0, len(parts), 2):
        fragment = parts[position]
        sentence = fragment
        # A citation written after a sentence break ("Fact. [1]") is validated
        # against the preceding sentence, otherwise an empty fragment would
        # always match. Only the fragment itself is rewritten.
        if previous and not _content_tokens(_CITATION.sub("", fragment)):
            sentence = f"{previous} {fragment}"
        claim = _CITATION.sub("", sentence)
        kept_here: set[int] = set()
        rebuilt: list[str] = []
        cursor = 0
        for match in _CITATION.finditer(fragment):
            rebuilt.append(fragment[cursor : match.start()])
            rebuilt.append(_validate(match, claim, kept_here))
            cursor = match.end()
        rebuilt.append(fragment[cursor:])
        parts[position] = "".join(rebuilt)
        previous = sentence
    answer = re.sub(r"[ \t]{2,}", " ", "".join(parts)).strip()

    if not kept and not had_citation and not is_refusal(answer):
        # The claim may be supported even when the model forgot the marker:
        # attach the best matching chunk instead of discarding the answer.
        best_index, best_score = 0, 0.0
        for position, context in enumerate(contexts, start=1):
            score = citation_overlap(answer, context, question_numbers)
            if score > best_score:
                best_index, best_score = position, score
        if best_index and best_score >= CITATION_SIMILARITY_THRESHOLD:
            logger.warning(
                "CITATION_AUTO_ADDED citation=[%d] score=%.3f", best_index, best_score
            )
            answer = f"{answer} [{best_index}]"
            kept.append(best_index)

    if bare_rejected and not kept:
        logger.warning("CITATION_NOT_GROUNDED answer has no valid citations")
        return SynthesisResult(
            "Not grounded in retrieved context", 0.0, False, (), literal_stripped, True
        )
    if is_refusal(answer):
        logger.info("CITATION_REFUSAL answer=%r", answer)
        return SynthesisResult(answer, 0.0, False, (), literal_stripped, bare_rejected)
    if not kept:
        logger.warning("CITATION_NOT_GROUNDED answer has no valid citations")
        return SynthesisResult(
            "Not grounded in retrieved context",
            0.0,
            False,
            (),
            literal_stripped,
            bare_rejected,
        )

    logger.info(
        "CITATION_CHECK kept=%d stripped=%d confidence=%.3f", len(kept), stripped, confidence
    )
    return SynthesisResult(
        answer, confidence, True, tuple(kept), literal_stripped, bare_rejected
    )


def _needs_citation_retry(result: SynthesisResult) -> bool:
    return (
        result.bare_rejected
        or result.literal_stripped
        or (not result.citations and not is_refusal(result.answer))
    )


async def synthesize_answer(
    llm: AgentLLM, query: str, contexts: Sequence[str], verification: str
) -> SynthesisResult:
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": _SYNTHESIZE_SYSTEM},
        {
            "role": "user",
            "content": (
                f"Question: {query}\n\nVerification: {verification}\n\n"
                f"Context:\n{_context_block(contexts)}"
            ),
        },
    ]
    raw = await llm.complete(messages)
    echo = _echo_match(query, raw.strip(), contexts)
    if echo is not None:
        logger.warning("ECHO_DETECTED chunk=[%d] similarity=%.3f", *echo)
        logger.warning("LLM_RETRY_ECHO reason=verbatim")
        raw = await llm.complete(
            [
                *messages,
                {"role": "assistant", "content": raw.strip()},
                {"role": "user", "content": _RETRY_ECHO},
            ]
        )
        echo = _echo_match(query, raw.strip(), contexts)
        if echo is not None:
            logger.warning("ECHO_DETECTED chunk=[%d] similarity=%.3f", *echo)
            return SynthesisResult(
                "Not grounded in retrieved context", 0.0, False, (), False, False
            )
        return check_citations(raw.strip(), contexts, query)
    result = check_citations(raw.strip(), contexts, query)
    if _needs_citation_retry(result):
        if result.bare_rejected:
            correction, reason = _RETRY_BARE, "bare"
        elif result.literal_stripped:
            correction, reason = _RETRY_CITATION, "literal"
        else:
            correction, reason = _RETRY_NO_CITATION, "no_citations"
        logger.warning("LLM_RETRY_CITATION reason=%s", reason)
        raw = await llm.complete(
            [
                *messages,
                {"role": "assistant", "content": raw.strip()},
                {"role": "user", "content": correction},
            ]
        )
        echo = _echo_match(query, raw.strip(), contexts)
        if echo is not None:
            logger.warning("ECHO_DETECTED chunk=[%d] similarity=%.3f", *echo)
            return SynthesisResult(
                "Not grounded in retrieved context", 0.0, False, (), False, False
            )
        result = check_citations(raw.strip(), contexts, query)
    return result
