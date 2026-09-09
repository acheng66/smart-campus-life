"""测试 RAG 上下文压缩只保留相关原文，不添加新事实。"""

from app.core.context_compression import compress_knowledge_context


def test_compression_selects_query_relevant_source_sentences_without_new_facts() -> None:
    content = "欢迎来到校园咖啡角。营业时间为每天八点到二十二点。优惠券不能兑换现金，也不能找零。店内提供自习座位。"

    result = compress_knowledge_context("优惠券可以提现吗或找零吗", content, max_chars=32)

    assert "优惠券不能兑换现金，也不能找零。" in result
    assert "自习座位" not in result
    assert result.endswith("…")
