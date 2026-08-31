"""Deterministic, grounded context compression for RAG presentation cards."""

from __future__ import annotations

import re


def _terms(query: str) -> list[str]:
    compact = re.sub(r"[^\u4e00-\u9fffA-Za-z0-9]", "", query)
    chinese_bigrams = [compact[index : index + 2] for index in range(max(0, len(compact) - 1))]
    words = re.findall(r"[A-Za-z0-9]{2,}", query.lower())
    return list(dict.fromkeys([*chinese_bigrams, *words]))[:16]


def _sentences(content: str) -> list[str]:
    return [item.strip() for item in re.split(r"(?<=[。！？；.!?;])\s*|\n+", content) if item.strip()]


def compress_knowledge_context(query: str, content: str, *, max_chars: int = 240) -> str:
    """Select relevant source sentences in source order; never generate new facts."""
    compact = re.sub(r"\s+", " ", content).strip()
    if len(compact) <= max_chars:
        return compact
    sentences = _sentences(content)
    if not sentences:
        return compact[: max_chars - 1].rstrip() + "…"
    terms = _terms(query)
    scored = [
        (sum(sentence.lower().count(term.lower()) for term in terms), -index, sentence)
        for index, sentence in enumerate(sentences)
    ]
    # Keep the strongest facts but return them in their original document order.
    selected_indexes = {-rank_index for score, rank_index, _ in sorted(scored, reverse=True) if score > 0}
    selected: list[str] = []
    length = 0
    for index, sentence in enumerate(sentences):
        if index not in selected_indexes and selected:
            continue
        separator = 1 if selected else 0
        if length + separator + len(sentence) > max_chars - 1:
            continue
        selected.append(sentence)
        length += separator + len(sentence)
        if length >= max_chars - 1:
            break
    if not selected:
        selected = [sentences[0][: max_chars - 1].rstrip()]
    result = " ".join(selected)
    return result if len(result) == len(compact) else result.rstrip() + "…"
