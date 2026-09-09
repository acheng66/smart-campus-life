"""测试知识文档解析、章节切片、文件格式处理和 OCR 降级。"""

from io import BytesIO

import fitz
from docx import Document

from app.core.knowledge_parser import ParsedSection, chunk_sections, parse_and_chunk, parse_document


def test_markdown_parser_keeps_headings_and_paragraph_boundaries() -> None:
    chunks = parse_and_chunk(
        "# 营业时间\n\n工作日 8:00 至 21:00。\n\n# 使用规则\n\n优惠券不可兑换现金。".encode(),
        "rules.md",
        "text/markdown",
        chunk_max_chars=200,
    )

    assert [(chunk.section_title, chunk.content) for chunk in chunks] == [
        ("营业时间", "工作日 8:00 至 21:00。"),
        ("使用规则", "优惠券不可兑换现金。"),
    ]


def test_html_parser_ignores_scripts_and_keeps_section_title() -> None:
    sections = parse_document(
        "<h2>停车说明</h2><p>北门可停车。</p><script>secret()</script><p>收费 2 元每小时。</p>".encode(),
        "notice.html",
        "text/html",
    )

    assert sections[0].title == "停车说明"
    assert sections[0].paragraphs == ("北门可停车。", "收费 2 元每小时。")


def test_docx_parser_uses_heading_styles_and_table_rows() -> None:
    document = Document()
    document.add_heading("预约规则", level=1)
    document.add_paragraph("需提前一天预约。")
    table = document.add_table(rows=1, cols=2)
    table.rows[0].cells[0].text = "电话"
    table.rows[0].cells[1].text = "12345"
    stream = BytesIO()
    document.save(stream)

    sections = parse_document(
        stream.getvalue(), "rules.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
    )

    assert sections[0].title == "预约规则"
    assert "需提前一天预约。" in sections[0].paragraphs
    assert "电话 | 12345" in sections[0].paragraphs


def test_chunking_keeps_paragraphs_and_one_paragraph_overlap() -> None:
    # The overlap is based on semantic paragraph units, not arbitrary trailing characters.
    chunks = chunk_sections(
        [ParsedSection("规则", ("A" * 100, "B" * 100, "C" * 100))], max_chars=220, overlap_paragraphs=1
    )

    assert len(chunks) == 2
    assert chunks[0].content == "A" * 100 + "\n" + "B" * 100
    assert chunks[1].content == "B" * 100 + "\n" + "C" * 100


def test_plain_text_automatically_uses_document_title_as_section_metadata() -> None:
    chunks = parse_and_chunk(
        "校园卡遗失后请到服务台挂失。\n\n补卡需要携带学生证。".encode(),
        "card.txt",
        "text/plain",
        default_section_title="校园卡服务说明",
        chunk_max_chars=200,
    )

    assert {chunk.section_title for chunk in chunks} == {"校园卡服务说明"}


def test_pdf_parser_uses_ocr_only_for_sparse_pages(monkeypatch) -> None:
    pdf = fitz.open()
    page = pdf.new_page()
    page.insert_text((72, 72), "x")
    content = pdf.tobytes()
    pdf.close()
    called: dict[str, object] = {}

    def fake_ocr(data: bytes, page_numbers, languages: str, dpi: int) -> dict[int, str]:
        called.update(page_numbers=list(page_numbers), languages=languages, dpi=dpi)
        assert data == content
        return {0: "扫描件识别出的文本"}

    monkeypatch.setattr("app.core.knowledge_parser._ocr_pdf_pages", fake_ocr)
    sections = parse_document(content, "scan.pdf", "application/pdf", ocr_enabled=True)

    assert sections[0].paragraphs == ("扫描件识别出的文本",)
    assert called == {"page_numbers": [0], "languages": "chi_sim+eng", "dpi": 200}
