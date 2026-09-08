"""Measure vector, keyword and deployed Hybrid RAG retrieval on labeled fixtures.

Run with the same RAG environment variables as the application.  A hit means
the labeled knowledge *chunk* is present in the first K retrieved chunks.
This evaluates retrieval only; it does not score LLM answer quality.
"""

from __future__ import annotations

import argparse
import math
from datetime import datetime, timezone
import json
import sys
from pathlib import Path
from statistics import mean
from time import perf_counter
from typing import Any, Callable

PROJECT_ROOT = Path(__file__).resolve().parents[1]
PYTHON_APP = PROJECT_ROOT / "smart-campus-life-python"
if str(PYTHON_APP) not in sys.path:
    sys.path.insert(0, str(PYTHON_APP))

from app.core.config import get_settings
from app.core.rag import _elasticsearch, _postgres, _vector_literal, embed, hybrid_search, is_configured


def vector_search(query: str, limit: int) -> list[int]:
    vector = _vector_literal(embed([query])[0])
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT chunk_id FROM rag_knowledge_chunk ORDER BY embedding <=> %s::vector LIMIT %s",
            (vector, limit),
        )
        return [int(row[0]) for row in cursor.fetchall()]


def keyword_search(query: str, limit: int) -> list[int]:
    settings = get_settings()
    response = _elasticsearch().search(
        index=settings.rag_elasticsearch_index,
        size=limit,
        query={"multi_match": {"query": query, "fields": ["title^3", "sectionTitle^2", "content"]}},
    )
    return [int(hit["_source"]["chunkId"]) for hit in response["hits"]["hits"]]


def deployed_hybrid_search(query: str, limit: int) -> list[int]:
    rows = hybrid_search(query, limit=limit, recent_context="无")
    # pgvector rows use ``chunk_id`` while Elasticsearch source rows use
    # ``chunkId``. RRF can retain either representation for a candidate.
    return [int(row["chunk_id"] if "chunk_id" in row else row["chunkId"]) for row in rows]


def target_chunks(cases: list[dict[str, Any]]) -> dict[tuple[int, str], int]:
    targets = {(int(case["targetShopId"]), str(case["targetSectionTitle"])) for case in cases}
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT chunk_id, shop_id, section_title FROM rag_knowledge_chunk")
        available = {(int(shop_id), str(section_title)): int(chunk_id) for chunk_id, shop_id, section_title in cursor.fetchall()}
    missing = targets - set(available)
    if missing:
        raise RuntimeError(f"索引缺少评测目标切片: {sorted(missing)}")
    return {target: available[target] for target in targets}


def expand_case_groups(groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Expand a labeled topic and its paraphrases into independently scored cases."""
    cases: list[dict[str, Any]] = []
    for group in groups:
        queries = group.get("queries") or ([group["query"]] if group.get("query") else [])
        if not queries:
            raise RuntimeError(f"评测组缺少 query/queries: {group.get('id', '<unknown>')}")
        for index, query in enumerate(queries, start=1):
            cases.append(
                {
                    "id": f"{group['id']}-{index}",
                    "query": str(query),
                    "targetShopId": group["targetShopId"],
                    "targetSectionTitle": group["targetSectionTitle"],
                }
            )
    return cases


def run_method(
    name: str,
    search: Callable[[str, int], list[int]],
    cases: list[dict[str, Any]],
    targets: dict[tuple[int, str], int],
    top_k: int,
) -> dict[str, Any]:
    results: list[dict[str, Any]] = []
    for case in cases:
        started = perf_counter()
        chunk_ids = search(str(case["query"]), top_k)
        elapsed_ms = round((perf_counter() - started) * 1000, 2)
        target = targets[(int(case["targetShopId"]), str(case["targetSectionTitle"]))]
        results.append(
            {
                "id": case["id"],
                "targetChunkId": target,
                "retrievedChunkIds": chunk_ids,
                "hitAt1": bool(chunk_ids and chunk_ids[0] == target),
                "hitAt3": target in chunk_ids[:3],
                "latencyMs": elapsed_ms,
            }
        )
    return {
        "name": name,
        "hitAt1": round(sum(item["hitAt1"] for item in results) / len(results) * 100, 2),
        "hitAt3": round(sum(item["hitAt3"] for item in results) / len(results) * 100, 2),
        "averageLatencyMs": round(mean(item["latencyMs"] for item in results), 2),
        "p95LatencyMs": sorted(item["latencyMs"] for item in results)[math.ceil(len(results) * 0.95) - 1],
        "cases": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate RAG retrieval fixtures")
    parser.add_argument("--cases", type=Path, default=PYTHON_APP / "benchmarks" / "rag_retrieval_cases.json")
    parser.add_argument("--report", type=Path, default=PYTHON_APP / "benchmarks" / "rag_retrieval_report.json")
    parser.add_argument("--top-k", type=int, default=3, choices=range(1, 11))
    args = parser.parse_args()

    if not is_configured():
        raise RuntimeError("请设置 RAG_ENABLED=true 和 RAG_EMBEDDING_API_KEY 后再评测")
    cases = expand_case_groups(json.loads(args.cases.read_text(encoding="utf-8")))
    if not cases:
        raise RuntimeError("评测集不能为空")
    targets = target_chunks(cases)
    methods = [
        run_method("vector", vector_search, cases, targets, args.top_k),
        run_method("keyword", keyword_search, cases, targets, args.top_k),
        run_method("hybrid", deployed_hybrid_search, cases, targets, args.top_k),
    ]
    report = {
        "evaluatedAt": datetime.now(timezone.utc).isoformat(),
        "rewriteFollowupsOnly": get_settings().rag_query_rewrite_followups_only,
        "caseCount": len(cases),
        "topK": args.top_k,
        "embeddingModel": get_settings().rag_embedding_model,
        "methods": methods,
        "notes": [
            "Hit@K 表示标准目标知识切片是否出现在前 K 个结果中。",
            "vector 与 keyword 使用原始问题；hybrid 使用项目已部署的查询改写、双路召回、RRF 和可选 Reranker。",
            "本评测集基于项目内 10 份合成商家知识资料，仅代表该固定基准集，不代表线上通用检索能力。",
        ],
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({key: value for key, value in report.items() if key != "methods"} | {
        "methods": [{key: method[key] for key in ("name", "hitAt1", "hitAt3", "averageLatencyMs")} for method in methods]
    }, ensure_ascii=False, indent=2))
    print(f"报告已写入: {args.report}")


if __name__ == "__main__":
    main()
