"""Hybrid pgvector + Elasticsearch knowledge indexing and retrieval."""

import atexit
import json
from functools import lru_cache
from hashlib import sha256
from collections.abc import Iterable
from typing import Any

import httpx
import psycopg
from elasticsearch import Elasticsearch

from app.core.config import get_settings
from app.core.http_client import model_http_client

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
    response = model_http_client().post(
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
    return _elasticsearch_client(settings.rag_elasticsearch_url)


@lru_cache(maxsize=4)
def _elasticsearch_client(url: str) -> Elasticsearch:
    client = Elasticsearch(url, request_timeout=10)
    atexit.register(client.close)
    return client


def rewrite_query(query: str, recent_context: str = "无") -> str:
    """Turn an elliptical follow-up into a standalone retrieval query, never an answer."""
    if not (settings.rag_query_rewrite_enabled and settings.agent_ai_enabled and settings.deepseek_api_key):
        return query
    if settings.rag_query_rewrite_followups_only and (
        not recent_context or recent_context == "无"
        or not any(word in query for word in ("这", "那", "它", "刚才", "上面", "前面", "还有", "呢"))
    ):
        return query
    safe_context = (recent_context or "无").replace("<", "＜").replace(">", "＞")[:600]
    safe_query = query.replace("<", "＜").replace(">", "＞")[:300]
    prompt = (
        "你是校园知识库查询改写器，不是问答助手。只输出一条不超过120字、可脱离上下文检索的中文短查询。"
        "只有当前问题含有‘这家、那张券、它’等指代时才用最近对话补全；不得新增店铺、券、库存、资格或活动事实。\n"
        f"<recent_context>{safe_context}</recent_context>\n<current_question>{safe_query}</current_question>"
    )
    try:
        response = model_http_client().post(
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
        response = model_http_client().post(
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
                physical_id VARCHAR(80) NOT NULL,
                business_id VARCHAR(64) NOT NULL,
                kind VARCHAR(32) NOT NULL,
                voucher_type VARCHAR(16) NOT NULL,
                status VARCHAR(16) NOT NULL,
                document_id BIGINT NOT NULL,
                document_version INTEGER NOT NULL,
                shop_id BIGINT NOT NULL,
                title TEXT,
                section_title TEXT,
                content TEXT NOT NULL,
                embedding vector({dimensions}) NOT NULL
            )"""
        )
        # Existing installations were created before the metadata fields.  The
        # source remains MySQL, so the worker can safely backfill them.
        cursor.execute("ALTER TABLE rag_knowledge_chunk ADD COLUMN IF NOT EXISTS physical_id VARCHAR(80)")
        cursor.execute("ALTER TABLE rag_knowledge_chunk ADD COLUMN IF NOT EXISTS business_id VARCHAR(64)")
        cursor.execute("ALTER TABLE rag_knowledge_chunk ADD COLUMN IF NOT EXISTS kind VARCHAR(32)")
        cursor.execute("ALTER TABLE rag_knowledge_chunk ADD COLUMN IF NOT EXISTS voucher_type VARCHAR(16)")
        cursor.execute("ALTER TABLE rag_knowledge_chunk ADD COLUMN IF NOT EXISTS status VARCHAR(16)")
        cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_rag_knowledge_shop ON rag_knowledge_chunk (shop_id, document_id)"
        )
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_rag_knowledge_metadata ON rag_knowledge_chunk (shop_id, kind, voucher_type, status)")
        cursor.execute(
            "CREATE INDEX IF NOT EXISTS idx_rag_knowledge_embedding "
            "ON rag_knowledge_chunk USING hnsw (embedding vector_cosine_ops)"
        )
    client = _elasticsearch()
    metadata_mapping = {
        "physicalId": {"type": "keyword"}, "businessId": {"type": "keyword"},
        "indexVersion": {"type": "integer"}, "kind": {"type": "keyword"},
        "shopId": {"type": "long"}, "voucherType": {"type": "keyword"},
        "status": {"type": "keyword"}, "documentId": {"type": "long"},
    }
    if not client.indices.exists(index=settings.rag_elasticsearch_index):
        client.indices.create(
            index=settings.rag_elasticsearch_index,
            mappings={
                "properties": {
                    **metadata_mapping, "chunkId": {"type": "long"},
                    "documentVersion": {"type": "integer"},
                    "shopId": {"type": "long"},
                    "title": {"type": "text", "analyzer": "cjk"},
                    "sectionTitle": {"type": "text", "analyzer": "cjk"},
                    "content": {"type": "text", "analyzer": "cjk"},
                }
            },
        )
    else:
        client.indices.put_mapping(index=settings.rag_elasticsearch_index, properties=metadata_mapping)


def ensure_shop_indexes() -> None:
    """Create a rebuildable merchant catalog for semantic + BM25 candidate recall."""
    dimensions = settings.rag_embedding_dimensions
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute("CREATE EXTENSION IF NOT EXISTS vector")
        cursor.execute(
            f"""CREATE TABLE IF NOT EXISTS rag_shop_catalog (
                shop_id BIGINT PRIMARY KEY, source_hash VARCHAR(64) NOT NULL, name TEXT NOT NULL,
                type_name TEXT, area TEXT, avg_price_yuan DOUBLE PRECISION, score DOUBLE PRECISION,
                x DOUBLE PRECISION, y DOUBLE PRECISION, content TEXT NOT NULL,
                embedding vector({dimensions}) NOT NULL)"""
        )
        cursor.execute("CREATE INDEX IF NOT EXISTS idx_rag_shop_embedding ON rag_shop_catalog USING hnsw (embedding vector_cosine_ops)")
    client = _elasticsearch()
    if not client.indices.exists(index=settings.rag_shop_elasticsearch_index):
        client.indices.create(
            index=settings.rag_shop_elasticsearch_index,
            mappings={"properties": {
                "shopId": {"type": "long"}, "sourceHash": {"type": "keyword"},
                "name": {"type": "text", "analyzer": "cjk"}, "typeName": {"type": "text", "analyzer": "cjk"},
                "area": {"type": "text", "analyzer": "cjk"}, "content": {"type": "text", "analyzer": "cjk"},
                "avgPriceYuan": {"type": "float"}, "score": {"type": "float"}, "x": {"type": "float"}, "y": {"type": "float"},
            }},
        )


def sync_shop_catalog(rows: Iterable[dict[str, Any]]) -> dict[str, int]:
    """Idempotently index changed merchant profiles; MySQL remains the source of truth."""
    if not is_configured():
        return {"indexed": 0, "deleted": 0}
    values = list(rows)
    prepared = []
    for row in values:
        content = "\n".join(filter(None, [
            f"商户：{row['name']}", f"类型：{row.get('type_name') or ''}", f"区域：{row.get('area') or ''}",
            f"人均：{row.get('avg_price_yuan') or 0} 元", f"评分：{row.get('score') or 0}",
            f"坐标：{row.get('x')},{row.get('y')}", f"标签：{row.get('tags') or ''}",
        ]))
        source_hash = sha256(content.encode()).hexdigest()
        prepared.append({**row, "content": content, "source_hash": source_hash})
    ensure_shop_indexes()
    with _postgres() as connection, connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
        cursor.execute("SELECT shop_id, source_hash FROM rag_shop_catalog")
        existing = {int(row["shop_id"]): row["source_hash"] for row in cursor.fetchall()}
        incoming = {int(row["id"]): row for row in prepared}
        removed = set(existing) - set(incoming)
        changed = [row for shop_id, row in incoming.items() if existing.get(shop_id) != row["source_hash"]]
        if removed:
            cursor.execute("DELETE FROM rag_shop_catalog WHERE shop_id = ANY(%s)", (list(removed),))
        if changed:
            vectors = embed([row["content"] for row in changed])
            for row, vector in zip(changed, vectors, strict=True):
                cursor.execute("""INSERT INTO rag_shop_catalog
                    (shop_id, source_hash, name, type_name, area, avg_price_yuan, score, x, y, content, embedding)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::vector)
                    ON CONFLICT (shop_id) DO UPDATE SET source_hash=EXCLUDED.source_hash, name=EXCLUDED.name,
                    type_name=EXCLUDED.type_name, area=EXCLUDED.area, avg_price_yuan=EXCLUDED.avg_price_yuan,
                    score=EXCLUDED.score, x=EXCLUDED.x, y=EXCLUDED.y, content=EXCLUDED.content, embedding=EXCLUDED.embedding""",
                    (row["id"], row["source_hash"], row["name"], row.get("type_name"), row.get("area"),
                     row.get("avg_price_yuan"), row.get("score"), row.get("x"), row.get("y"), row["content"], _vector_literal(vector)))
    client = _elasticsearch()
    if removed:
        client.delete_by_query(index=settings.rag_shop_elasticsearch_index, query={"terms": {"shopId": list(removed)}}, conflicts="proceed", refresh=True)
    operations = []
    for row in prepared:
        operations.extend([{"index": {"_index": settings.rag_shop_elasticsearch_index, "_id": str(row["id"])}}, {
            "shopId": row["id"], "sourceHash": row["source_hash"], "name": row["name"], "typeName": row.get("type_name"),
            "area": row.get("area"), "content": row["content"], "avgPriceYuan": row.get("avg_price_yuan"),
            "score": row.get("score"), "x": row.get("x"), "y": row.get("y"),
        }])
    if operations:
        client.bulk(operations=operations, refresh="wait_for")
    return {"indexed": len(prepared), "deleted": len(removed)}


def hybrid_shop_search(query: str, filters: dict[str, Any], limit: int = 12) -> list[int]:
    """Semantic and BM25 merchant recall. Final business filters run again in MySQL."""
    if not is_configured():
        return []
    ensure_shop_indexes()
    vector = _vector_literal(embed([query])[0])
    max_price, min_score = filters.get("maxAvgPrice"), filters.get("minScore")
    clauses, parameters = [], []
    if isinstance(max_price, (int, float)):
        clauses.append("avg_price_yuan <= %s"); parameters.append(float(max_price))
    if isinstance(min_score, (int, float)):
        clauses.append("score >= %s"); parameters.append(float(min_score))
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    with _postgres() as connection, connection.cursor(row_factory=psycopg.rows.dict_row) as cursor:
        cursor.execute(f"SELECT shop_id FROM rag_shop_catalog{where} ORDER BY embedding <=> %s::vector LIMIT %s", parameters + [vector, limit])
        vector_ids = [int(row["shop_id"]) for row in cursor.fetchall()]
    filters_es = []
    if isinstance(max_price, (int, float)): filters_es.append({"range": {"avgPriceYuan": {"lte": max_price}}})
    if isinstance(min_score, (int, float)): filters_es.append({"range": {"score": {"gte": min_score}}})
    text = {"multi_match": {"query": query, "fields": ["name^4", "typeName^3", "area^2", "content"]}}
    response = _elasticsearch().search(index=settings.rag_shop_elasticsearch_index, size=limit, query={"bool": {"must": [text], "filter": filters_es}})
    keyword_ids = [int(hit["_source"]["shopId"]) for hit in response["hits"]["hits"]]
    scores: dict[int, float] = {}
    for rows in (vector_ids, keyword_ids):
        for rank, shop_id in enumerate(rows, 1): scores[shop_id] = scores.get(shop_id, 0) + 1 / (60 + rank)
    return [shop_id for shop_id, _ in sorted(scores.items(), key=lambda entry: entry[1], reverse=True)[:limit]]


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
                (chunk_id, physical_id, business_id, kind, voucher_type, status, document_id, document_version, shop_id, title, section_title, content, embedding)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::vector)""",
                (
                    row["id"], row["physical_id"], row["business_id"], row["kind"], row["voucher_type"], row["status"],
                    row["document_id"], row["document_version"], row["shop_id"], row["title"], row["section_title"], row["content"], _vector_literal(vector),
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
                    "physicalId": row["physical_id"], "businessId": row["business_id"],
                    "indexVersion": row["document_version"], "kind": row["kind"], "voucherType": row["voucher_type"],
                    "status": row["status"], "chunkId": row["id"], "documentId": row["document_id"],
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


def metadata_backfill_needed() -> bool:
    """True while an index created before metadata support still has legacy rows."""
    ensure_indexes()
    with _postgres() as connection, connection.cursor() as cursor:
        cursor.execute(
            """SELECT EXISTS (SELECT 1 FROM rag_knowledge_chunk
               WHERE physical_id IS NULL OR business_id IS NULL OR kind IS NULL
                  OR voucher_type IS NULL OR status IS NULL)"""
        )
        postgres_missing = bool(cursor.fetchone()[0])
    elastic_missing = _elasticsearch().count(
        index=settings.rag_elasticsearch_index,
        query={"bool": {"must_not": [{"exists": {"field": "physicalId"}}]}},
    )["count"] > 0
    return postgres_missing or elastic_missing


def hybrid_search(
    query: str,
    limit: int | None = None,
    recent_context: str = "无",
    shop_id: int | None = None,
    document_id: int | None = None,
    kind: str | None = None,
    voucher_type: str | None = None,
    business_id: str | None = None,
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
            filters = []
            for field, value in (("shop_id", shop_id), ("document_id", document_id), ("kind", kind), ("voucher_type", voucher_type), ("business_id", business_id)):
                if value is not None:
                    filters.append(f"{field} = %s")
                    parameters.append(value)
            if filters:
                statement += " WHERE " + " AND ".join(filters)
            statement += " ORDER BY embedding <=> %s::vector LIMIT %s"
            parameters.extend([vector, max(top_k * 4, 12)])
            cursor.execute(statement, parameters)
            vector_groups.append([dict(row) for row in cursor.fetchall()])
    keyword_groups = []
    for candidate_query in queries:
        text_query = {"multi_match": {"query": candidate_query, "fields": ["title^3", "sectionTitle^2", "content"]}}
        search_query: dict[str, Any] = text_query
        metadata_filters = []
        for field, value in (("shopId", shop_id), ("documentId", document_id), ("kind", kind), ("voucherType", voucher_type), ("businessId", business_id)):
            if value is not None:
                metadata_filters.append({"term": {field: value}})
        if metadata_filters:
            search_query = {"bool": {"must": [text_query], "filter": metadata_filters}}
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
