"""测试混合 RAG 对商户等精确元数据过滤在双索引中一致生效。"""

from contextlib import contextmanager

from app.core import rag


def test_hybrid_search_applies_shop_id_to_both_external_indexes(monkeypatch) -> None:
    executed: list[tuple[str, list]] = []
    search_queries: list[dict] = []

    class Cursor:
        def execute(self, statement, parameters):
            executed.append((statement, parameters))

        def fetchall(self):
            return [{"chunk_id": 7, "document_id": 1, "shop_id": 42, "title": "规则", "section_title": "营业", "content": "营业到晚上十点"}]

    class Connection:
        def cursor(self, **_):
            @contextmanager
            def manager():
                yield Cursor()
            return manager()

    @contextmanager
    def postgres():
        yield Connection()

    class Elasticsearch:
        def search(self, **kwargs):
            search_queries.append(kwargs["query"])
            return {"hits": {"hits": [{"_source": {"chunkId": 7, "shopId": 42, "content": "营业到晚上十点"}}]}}

    monkeypatch.setattr(rag, "is_configured", lambda: True)
    monkeypatch.setattr(rag, "embed", lambda texts: [[0.1] for _ in texts])
    monkeypatch.setattr(rag, "rewrite_query", lambda query, _: query)
    monkeypatch.setattr(rag, "_vector_literal", lambda _: "[0.1]")
    monkeypatch.setattr(rag, "_postgres", postgres)
    monkeypatch.setattr(rag, "_elasticsearch", Elasticsearch)
    monkeypatch.setattr(rag, "_rerank", lambda _, candidates, limit: (candidates[:limit], False))

    rows = rag.hybrid_search("几点关门", shop_id=42)

    assert rows[0]["shop_id"] == 42
    assert "WHERE shop_id = %s" in executed[0][0]
    assert executed[0][1][0] == 42
    assert search_queries[0]["bool"]["filter"] == [{"term": {"shopId": 42}}]
