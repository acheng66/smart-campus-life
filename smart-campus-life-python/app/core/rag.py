"""Hybrid pgvector + Elasticsearch knowledge indexing and retrieval."""

import json
from collections.abc import Iterable
from typing import Any

import httpx
import psycopg
from elasticsearch import Elasticsearch

from app.core.config import get_settings

settings = get_settings()


def is_configured() -> bool:
    return settings.rag_enabled and bool(settings.rag_embedding_api_key)


def _vector_literal(values: list[float]) -> str:
    return "[" + ",".join(f"{value:.8f}" for value in values) + "]"


def _openai_v1_base_url(base_url: str) -> str:
    """Accept both Java's SiliconFlow root URL and an explicit OpenAI ``/v1`` URL."""
    normalized = base_url.rstrip("/")
    return normalized if normalized.endswith("/v1") else f"{normalized}/v1"


def embed(texts: list[str]) -> list[list[float]]:
    if not is_configured():
        raise RuntimeError("RAG Embedding 服务未配置")
    response = httpx.post(
        f"{_openai_v1_base_url(settings.rag_embedding_base_url)}/embeddings",
        headers={"Authorization": f"Bearer {settings.rag_embedding_api_key}"},
        json={"model": settings.rag_embedding_model, "input": texts},
        timeout=30.0,
    )
    response.raise_for_status()
    vectors = [item["embedding"] for item in response.json()["data"]]
    if len(vectors) != len(texts) or any(len(vector) != settings.rag_embedding_dimensions for vector in vectors):
        raise RuntimeError("Embedding 维度与 RAG_EMBEDDING_DIMENSIONS 不一致")
    return vectors


def _postgres() -> psycopg.Connection:
    return psycopg.connect(settings.rag_database_url)


def _elasticsearch() -> Elasticsearch:
    return Elasticsearch(settings.rag_elasticsearch_url, request_timeout=10)


def rewrite_query(query: str, recent_context: str = "无") -> str:
    """Turn an elliptical follow-up into a standalone retrieval query, never an answer."""
    if not (settings.rag_query_rewrite_enabled and settings.agent_ai_enabled and settings.deepseek_api_key):
        return query
    safe_context = (recent_context or "无").replace("<", "＜").replace(">", "＞")[:600]
    safe_query = query.replace("<", "＜").replace(">", "＞")[:300]
    prompt = (
        "你是校园知识库查询改写器，不是问答助手。只输出一条不超过120字、可脱离上下文检索的中文短查询。"
        "只有当前问题含有‘这家、那张券、它’等指代时才用最近对话补全；不得新增店铺、券、库存、资格或活动事实。\n"
        f"<recent_context>{safe_context}</recent_context>\n<current_question>{safe_query}</current_question>"
    )
    try:
        response = httpx.post(
            f"{settings.deepseek_base_url.rstrip('/')}/chat/completions",
            headers={"Authorization": f"Bearer {settings.deepseek_api_key}"},
            json={"model": settings.deepseek_model, "temperature": 0, "messages": [{"role": "user", "content": prompt}]},
            timeout=12.0,
        )
        response.raise_for_status()
        rewritten = str(response.json()["choices"][0]["message"]["content"] or "").replace("\n", " ").strip()
        return rewritten[:120] if rewritten else query
    except (httpx.HTTPError, KeyError, IndexError, TypeError, ValueError):
        return query


def _rerank(query: str, candidates: list[dict[str, Any]], limit: int) -> tuple[list[dict[str, Any]], bool]:
    """Use SiliconFlow's reranker after RRF; a failed enhancer never discards grounded recall."""
    api_key = settings.rag_reranker_api_key or settings.rag_embedding_api_key
    if not (settings.rag_reranker_enabled and api_key and len(candidates) > 1):
        return candidates[:limit], False
    try:
        response = httpx.post(
            f"{settings.rag_reranker_base_url.rstrip('/')}/v1/rerank",
            headers={"Authorization": f"Bearer {api_key}"},
            json={
                "model": settings.rag_reranker_model,
                "query": query,
                "documents": [str(row.get("content", "")) for row in candidates],
                "top_n": min(limit, len(candidates)),
                "return_documents": False,
            },
            timeout=15.0,
        )
        response.raise_for_status()
        ranked: list[tuple[float, dict[str, Any]]] = []
        for item in response.json().get("results", []):
            index = item.get("index")
            if isinstance(index, int) and 0 <= index < len(candidates):
                ranked.append((float(item.get("relevance_score", 0)), candidates[index]))
        if not ranked:
            return candidates[:limit], False
        ranked.sort(key=lambda value: value[0], reverse=True)
        result = []
        for score, row in ranked[:limit]:
            row["ragRerankScore"] = score
            result.append(row)
        return result, True
    except (httpx.HTTPError, KeyError, TypeError, ValueError):
        return candidates[:limit], False


def ensure_indexes() -> None:
    """Create external indexes once; all source facts remain rebuildable from MySQL chunks."""
    dimensions = settings.rag_embedding_dimensions
    if not 1 <= dimensions <= 4096:
        raise RuntimeError("RAG_EMBEDDING_DIMENSIONS 必须在 1 到 4096 之间")
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE EXTENSION IF NOT EXISTS vector")
        cursor.execute(
            f"""CREATE TABLE IF NOT EXISTS rag_knowledge_chunk (
                chunk_id BIGINT PRIMARY KEY,
                document_id BIGINT NOT NULL,
                document_version INTEGER NOT NULL,
                shop_id BIGINT NOT NULL,
                title TEXT,
                section_title TEXT,
                content TEXT NOT NULL,
                embedding vector({dimensions}) NOT NULL
            )"""
        )
        cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_rag_knowledge_shop ON rag_knowledge_chunk (shop_id, document_id)"
        )
        cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_rag_knowledge_embedding "
            "ON rag_knowledge_chunk USING hnsw (embedding vector_cosine_ops)"
        )
    client = _elasticsearch()
    if not client.indices.exists(index=settings.rag_elasticsearch_index):
        client.indices.create(
            index=settings.rag_elasticsearch_index,
            mappings={
                "properties": {
                    "chunkId": {"type": "long"},
                    "documentId": {"type": "long"},
                    "documentVersion": {"type": "integer"},
                    "shopId": {"type": "long"},
                    "title": {"type": "text", "analyzer": "cjk"},
                    "sectionTitle": {"type": "text", "analyzer": "cjk"},
                    "content": {"type": "text", "analyzer": "cjk"},
                }
            },
        )


def replace_document(document_id: int, document_version: int, chunks: Iterable[dict[str, Any]]) -> None:
    rows = list(chunks)
    ensure_indexes()
    vectors = embed([row["content"] for row in rows]) if rows else []
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute(
            "DELETE FROM rag_knowledge_chunk WHERE document_id = %s AND document_version <= %s",
            (document_id, document_version),
        )
        for row, vector in zip(rows, vectors, strict=True):
            cursor.execute(
                """INSERT INTO rag_knowledge_chunk
                (chunk_id, document_id, document_version, shop_id, title, section_title, content, embedding)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s::vector)""",
                (
                    row["id"], row["document_id"], row["document_version"], row["shop_id"], row["title"],
                    row["section_title"], row["content"], _vector_literal(vector),
                ),
            )
    client = _elasticsearch()
    client.delete_by_query(
        index=settings.rag_elasticsearch_index,
        query={"bool": {"filter": [
            {"term": {"documentId": document_id}},
            {"range": {"documentVersion": {"lte": document_version}}},
        ]}},
        conflicts="proceed",
        refresh=True,
    )
    operations: list[dict[str, Any]] = []
    for row in rows:
        operations.extend(
            [
                {"index": {"_index": settings.rag_elasticsearch_index, "_id": str(row["id"])}},
                {
                    "chunkId": row["id"], "documentId": row["document_id"],
                    "documentVersion": row["document_version"], "shopId": row["shop_id"],
                    "title": row["title"], "sectionTitle": row["section_title"], "content": row["content"],
                },
            ]
        )
    if operations:
        client.bulk(operations=operations, refresh="wait_for")


def delete_document(document_id: int, document_version: int) -> None:
    ensure_indexes()
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute(
            "DELETE FROM rag_knowledge_chunk WHERE document_id = %s AND document_version = %s",
            (document_id, document_version),
        )
    _elasticsearch().delete_by_query(
        index=settings.rag_elasticsearch_index,
        query={"bool": {"filter": [
            {"term": {"documentId": document_id}},
            {"term": {"documentVersion": document_version}},
        ]}},
        conflicts="proceed",
        refresh=True,
    )


def index_inventory() -> tuple[dict[tuple[int, int], int], dict[tuple[int, int], int]]:
    """Return per-document/version chunk counts from pgvector and Elasticsearch."""
    ensure_indexes()
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute(
            """SELECT document_id, document_version, COUNT(*)
            FROM rag_knowledge_chunk GROUP BY document_id, document_version"""
        )
        postgres_inventory = {(int(doc_id), int(version)): int(count) for doc_id, version, count in cursor.fetchall()}
    elastic_inventory: dict[tuple[int, int], int] = {}
    after_key: dict[str, Any] | None = None
    while True:
        aggregation: dict[str, Any] = {
            "composite": {
                "size": min(settings.rag_reconcile_max_documents, 500),
                "sources": [
                    {"documentId": {"terms": {"field": "documentId"}}},
                    {"documentVersion": {"terms": {"field": "documentVersion"}}},
                ],
            },
            "aggs": {"chunkCount": {"value_count": {"field": "chunkId"}}},
        }
        if after_key:
            aggregation["composite"]["after"] = after_key
        response = _elasticsearch().search(
            index=settings.rag_elasticsearch_index,
            size=0,
            aggs={"documents": aggregation},
        )
        documents = response.get("aggregations", {}).get("documents", {})
        for bucket in documents.get("buckets", []):
            key = bucket["key"]
            elastic_inventory[(int(key["documentId"]), int(key["documentVersion"]))] = int(
                bucket["chunkCount"]["value"]
            )
        after_key = documents.get("after_key")
        if not after_key:
            break
    return postgres_inventory, elastic_inventory


def hybrid_search(
    query: str,
    limit: int | None = None,
    recent_context: str = "无",
    shop_id: int | None = None,
) -> list[dict[str, Any]]:
    """Fuse vector and BM25 ranks with reciprocal rank fusion."""
    if not is_configured():
        return []
    top_k = limit or settings.rag_final_top_k
    rewritten = rewrite_query(query, recent_context)
    queries = list(dict.fromkeys([query, rewritten]))
    vectors = [_vector_literal(vector) for vector in embed(queries)]
    vector_groups: list[list[dict[str, Any]]] = []
    with _postgres() as connection, connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
        for vector in vectors:
            statement = """SELECT chunk_id, document_id, document_version, shop_id, title, section_title, content
                FROM rag_knowledge_chunk"""
            parameters: list[Any] = []
            if shop_id is not None:
                statement += " WHERE shop_id = %s"
                parameters.append(shop_id)
            statement += " ORDER BY embedding <=> %s::vector LIMIT %s"
            parameters.extend([vector, max(top_k * 4, 12)])
            cursor.execute(statement, parameters)
            vector_groups.append([dict(row) for row in cursor.fetchall()])
    keyword_groups = []
    for candidate_query in queries:
        text_query = {"multi_match": {"query": candidate_query, "fields": ["title^3", "sectionTitle^2", "content"]}}
        search_query: dict[str, Any] = text_query
        if shop_id is not None:
            search_query = {"bool": {"must": [text_query], "filter": [{"term": {"shopId": shop_id}}]}}
        response = _elasticsearch().search(
            index=settings.rag_elasticsearch_index,
            size=max(top_k * 4, 12),
            query=search_query,
        )
        keyword_groups.append([hit["_source"] for hit in response["hits"]["hits"]])
    fused: dict[int, tuple[float, dict[str, Any]]] = {}
    for vector_rows in vector_groups:
        for rank, row in enumerate(vector_rows, start=1):
            chunk_id = int(row["chunk_id"])
            score, _ = fused.get(chunk_id, (0.0, row))
            fused[chunk_id] = (score + 1 / (60 + rank), row)
    for keyword_rows in keyword_groups:
        for rank, row in enumerate(keyword_rows, start=1):
            chunk_id = int(row["chunkId"])
            score, existing = fused.get(chunk_id, (0.0, row))
            fused[chunk_id] = (score + 1 / (60 + rank), existing)
    candidates = []
    for score, row in sorted(fused.values(), key=lambda entry: entry[0], reverse=True):
        row["ragRrfScore"] = score
        candidates.append(row)
    reranked, reranked_applied = _rerank(rewritten, candidates, top_k)
    confident = [
        row
        for row in reranked
        if float(row.get("ragRrfScore", 0)) >= settings.rag_min_rrf_score
        and (not reranked_applied or float(row.get("ragRerankScore", 0)) >= settings.rag_min_rerank_score)
    ]
    if not confident:
        return []
    for row in confident:
        row["ragOriginalQuery"] = query
        row["ragRewrittenQuery"] = rewritten
        row["ragReranked"] = reranked_applied
    return confident
