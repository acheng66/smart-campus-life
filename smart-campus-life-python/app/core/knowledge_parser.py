"""Private knowledge-document parsing and structure-aware chunking.

The MySQL chunk table is the durable source of truth for every downstream RAG
index.  Keep parsing here, instead of in the HTTP router, so uploads and
future asynchronous reprocessing use exactly the same rules.
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import Path
from typing import Iterable
from urllib.parse import urljoin

import httpx
from docx import Document
from pypdf import PdfReader


SUPPORTED_SUFFIXES = {".txt", ".md", ".markdown", ".html", ".htm", ".pdf", ".docx", ".doc", ".rtf"}
NATIVE_SUFFIXES = {".txt", ".md", ".markdown", ".html", ".htm", ".pdf", ".docx"}


class KnowledgeParseError(ValueError):
    """The upload is valid but no safe, usable text could be extracted."""


@dataclass(frozen=True)
class ParsedSection:
    title: str | None
    paragraphs: tuple[str, ...]


@dataclass(frozen=True)
class ParsedChunk:
    section_title: str | None
    content: str


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", text.replace("\x00", " ")).strip()


def _limit_title(value: str | None) -> str | None:
    value = _clean(value or "")
    return value[:200] if value else None


def _split_long_paragraph(paragraph: str, limit: int) -> list[str]:
    """Use sentence-ish boundaries before falling back to a hard character cut."""
    paragraph = _clean(paragraph)
    if len(paragraph) <= limit:
        return [paragraph] if paragraph else []
    sentences = re.split(r"(?<=[。！？；.!?;])\s*", paragraph)
    parts: list[str] = []
    current = ""
    for sentence in sentences:
        if not sentence:
            continue
        if current and len(current) + 1 + len(sentence) > limit:
            parts.append(current)
            current = sentence
        else:
            current = f"{current} {sentence}".strip()
    if current:
        parts.append(current)
    result: list[str] = []
    for part in parts:
        if len(part) <= limit:
            result.append(part)
            continue
        result.extend(part[index : index + limit] for index in range(0, len(part), limit))
    return result


def _automatic_section_title(paragraphs: list[str], fallback: str | None) -> str | None:
    """Give unstructured uploads useful metadata without pretending it is a real heading."""
    first = _clean(paragraphs[0]) if paragraphs else ""
    labelled = re.match(r"^(.{2,40}?)[：:]\s*\S", first)
    if labelled:
        return _limit_title(labelled.group(1))
    if 2 <= len(first) <= 32 and not re.search(r"[。！？；.!?;]", first):
        return _limit_title(first)
    return _limit_title(fallback)


def chunk_sections(
    sections: Iterable[ParsedSection],
    *,
    max_chars: int = 900,
    overlap_paragraphs: int = 1,
    default_section_title: str | None = None,
) -> list[ParsedChunk]:
    """Pack whole paragraphs by section, preserving a small paragraph overlap.

    A heading is stored as metadata rather than duplicated into content.  Both
    pgvector and Elasticsearch already index ``section_title`` separately.
    """
    if max_chars < 200:
        raise ValueError("max_chars must be at least 200")
    chunks: list[ParsedChunk] = []
    for section in sections:
        paragraphs = [
            part
            for paragraph in section.paragraphs
            for part in _split_long_paragraph(paragraph, max_chars)
            if part
        ]
        section_title = _limit_title(section.title) or _automatic_section_title(paragraphs, default_section_title)
        current: list[str] = []
        current_size = 0
        for paragraph in paragraphs:
            separator = 1 if current else 0
            if current and current_size + separator + len(paragraph) > max_chars:
                chunks.append(ParsedChunk(section_title, "\n".join(current)))
                current = current[-overlap_paragraphs:] if overlap_paragraphs else []
                current_size = sum(len(item) for item in current) + max(0, len(current) - 1)
            current.append(paragraph)
            current_size += (1 if len(current) > 1 else 0) + len(paragraph)
        if current:
            chunks.append(ParsedChunk(section_title, "\n".join(current)))
    return chunks


def _sections_from_heading_lines(lines: Iterable[str]) -> list[ParsedSection]:
    sections: list[ParsedSection] = []
    current_title: str | None = None
    paragraphs: list[str] = []

    def flush() -> None:
        nonlocal paragraphs
        if paragraphs:
            sections.append(ParsedSection(current_title, tuple(paragraphs)))
        paragraphs = []

    for raw in lines:
        line = raw.strip()
        markdown_heading = re.match(r"^#{1,6}\s+(.+?)\s*#*$", line)
        if markdown_heading:
            flush()
            current_title = _limit_title(markdown_heading.group(1))
        elif line:
            paragraphs.append(_clean(line))
    flush()
    return sections


class _StructuredHtmlParser(HTMLParser):
    """Small dependency-free HTML parser retaining heading/paragraph boundaries."""

    block_tags = {"p", "li", "div", "blockquote", "td", "th", "pre"}
    heading_tags = {f"h{number}" for number in range(1, 7)}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.sections: list[ParsedSection] = []
        self.current_title: str | None = None
        self.paragraphs: list[str] = []
        self._tag_stack: list[str] = []
        self._buffer: list[str] = []

    def _flush_text(self) -> None:
        text = _clean("".join(self._buffer))
        self._buffer = []
        if text:
            self.paragraphs.append(text)

    def _flush_section(self) -> None:
        self._flush_text()
        if self.paragraphs:
            self.sections.append(ParsedSection(self.current_title, tuple(self.paragraphs)))
        self.paragraphs = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        tag = tag.lower()
        if tag in self.heading_tags:
            self._flush_section()
        elif tag in self.block_tags:
            self._flush_text()
        if tag == "br":
            self._flush_text()
            return
        self._tag_stack.append(tag)

    def handle_endtag(self, tag: str) -> None:
        tag = tag.lower()
        if tag in self.heading_tags:
            title = _clean("".join(self._buffer))
            self._buffer = []
            self.current_title = _limit_title(title)
        elif tag in self.block_tags:
            self._flush_text()
        for index in range(len(self._tag_stack) - 1, -1, -1):
            if self._tag_stack[index] == tag:
                del self._tag_stack[index:]
                break

    def handle_data(self, data: str) -> None:
        if not any(tag in {"script", "style", "noscript"} for tag in self._tag_stack):
            self._buffer.append(data)

    def close_sections(self) -> list[ParsedSection]:
        self.close()
        self._flush_section()
        return self.sections


def _parse_markdown_or_text(content: bytes, suffix: str) -> list[ParsedSection]:
    text = content.decode("utf-8", errors="replace")
    if suffix in {".md", ".markdown"}:
        return _sections_from_heading_lines(text.splitlines())
    paragraphs = tuple(_clean(part) for part in re.split(r"\n\s*\n", text) if _clean(part))
    return [ParsedSection(None, paragraphs)] if paragraphs else []


def _parse_html(content: bytes) -> list[ParsedSection]:
    parser = _StructuredHtmlParser()
    parser.feed(content.decode("utf-8", errors="replace"))
    return parser.close_sections()


def _parse_docx(content: bytes) -> list[ParsedSection]:
    try:
        document = Document(io.BytesIO(content))
    except Exception as exc:  # pragma: no cover - library-specific errors
        raise KnowledgeParseError("Word 文件无法解析") from exc
    sections: list[ParsedSection] = []
    current_title: str | None = None
    paragraphs: list[str] = []

    def flush() -> None:
        nonlocal paragraphs
        if paragraphs:
            sections.append(ParsedSection(current_title, tuple(paragraphs)))
        paragraphs = []

    for paragraph in document.paragraphs:
        text = _clean(paragraph.text)
        if not text:
            continue
        style_name = (paragraph.style.name if paragraph.style else "").lower()
        if "heading" in style_name or "标题" in style_name:
            flush()
            current_title = _limit_title(text)
        else:
            paragraphs.append(text)
    for table in document.tables:
        for row in table.rows:
            values = [_clean(cell.text) for cell in row.cells]
            line = " | ".join(value for value in values if value)
            if line:
                paragraphs.append(line)
    flush()
    return sections


def _pdf_page_text(content: bytes) -> list[str]:
    try:
        reader = PdfReader(io.BytesIO(content))
        return [_clean(page.extract_text() or "") for page in reader.pages]
    except Exception as exc:  # pragma: no cover - library-specific errors
        raise KnowledgeParseError("PDF 文件无法读取") from exc


def _ocr_pdf_pages(content: bytes, page_numbers: Iterable[int], languages: str, dpi: int) -> dict[int, str]:
    try:
        import fitz  # PyMuPDF
        import pytesseract
        from PIL import Image
    except ImportError as exc:  # pragma: no cover - dependencies are shipped in Docker
        raise KnowledgeParseError("当前服务未安装 OCR 组件") from exc
    try:
        document = fitz.open(stream=content, filetype="pdf")
        scale = max(1.0, dpi / 72)
        result: dict[int, str] = {}
        for number in page_numbers:
            pixmap = document.load_page(number).get_pixmap(matrix=fitz.Matrix(scale, scale), alpha=False)
            image = Image.open(io.BytesIO(pixmap.tobytes("png")))
            text = pytesseract.image_to_string(image, lang=languages, config="--psm 6")
            result[number] = _clean(text)
        document.close()
        return result
    except pytesseract.TesseractNotFoundError as exc:  # type: ignore[name-defined]
        raise KnowledgeParseError("OCR 引擎未安装；请在部署环境安装 Tesseract 中文语言包") from exc
    except Exception as exc:  # pragma: no cover - runtime input/environment errors
        raise KnowledgeParseError("扫描版 PDF OCR 失败") from exc


def _parse_pdf(
    content: bytes,
    *,
    ocr_enabled: bool,
    ocr_languages: str,
    ocr_min_chars_per_page: int,
    ocr_dpi: int,
) -> list[ParsedSection]:
    pages = _pdf_page_text(content)
    sparse_pages = [index for index, text in enumerate(pages) if len(text) < ocr_min_chars_per_page]
    if sparse_pages and ocr_enabled:
        ocr = _ocr_pdf_pages(content, sparse_pages, ocr_languages, ocr_dpi)
        pages = [ocr.get(index) or text for index, text in enumerate(pages)]
    sections = [ParsedSection(f"第 {index + 1} 页", (text,)) for index, text in enumerate(pages) if text]
    return sections


def _parse_with_tika(content: bytes, mime_type: str | None, tika_server_url: str) -> list[ParsedSection]:
    endpoint = urljoin(tika_server_url.rstrip("/") + "/", "tika")
    try:
        response = httpx.put(
            endpoint,
            content=content,
            headers={"Accept": "text/plain", "Content-Type": mime_type or "application/octet-stream"},
            timeout=30,
        )
        response.raise_for_status()
    except httpx.HTTPError as exc:
        raise KnowledgeParseError("Tika 解析服务不可用") from exc
    text = response.text
    paragraphs = tuple(_clean(part) for part in re.split(r"\n\s*\n", text) if _clean(part))
    return [ParsedSection(None, paragraphs)] if paragraphs else []


def parse_document(
    content: bytes,
    filename: str,
    mime_type: str | None,
    *,
    tika_server_url: str = "",
    ocr_enabled: bool = True,
    ocr_languages: str = "chi_sim+eng",
    ocr_min_chars_per_page: int = 20,
    ocr_dpi: int = 200,
) -> list[ParsedSection]:
    """Extract document structure, using Tika only for legacy/fallback formats."""
    suffix = Path(filename).suffix.lower()
    if suffix not in SUPPORTED_SUFFIXES:
        raise KnowledgeParseError("仅支持 TXT、Markdown、HTML、PDF、Word、RTF 等资料")
    try:
        if suffix in {".txt", ".md", ".markdown"}:
            sections = _parse_markdown_or_text(content, suffix)
        elif suffix in {".html", ".htm"}:
            sections = _parse_html(content)
        elif suffix == ".docx":
            sections = _parse_docx(content)
        elif suffix == ".pdf":
            sections = _parse_pdf(
                content,
                ocr_enabled=ocr_enabled,
                ocr_languages=ocr_languages,
                ocr_min_chars_per_page=ocr_min_chars_per_page,
                ocr_dpi=ocr_dpi,
            )
        else:
            sections = []
    except KnowledgeParseError:
        if not tika_server_url or suffix not in NATIVE_SUFFIXES:
            raise
        sections = []

    if not sections and tika_server_url:
        sections = _parse_with_tika(content, mime_type, tika_server_url)
    if not any(section.paragraphs for section in sections):
        raise KnowledgeParseError("资料中没有可解析的文本")
    return sections


def parse_and_chunk(
    content: bytes,
    filename: str,
    mime_type: str | None,
    *,
    tika_server_url: str = "",
    ocr_enabled: bool = True,
    ocr_languages: str = "chi_sim+eng",
    ocr_min_chars_per_page: int = 20,
    ocr_dpi: int = 200,
    chunk_max_chars: int = 900,
    chunk_overlap_paragraphs: int = 1,
    default_section_title: str | None = None,
) -> list[ParsedChunk]:
    sections = parse_document(
        content,
        filename,
        mime_type,
        tika_server_url=tika_server_url,
        ocr_enabled=ocr_enabled,
        ocr_languages=ocr_languages,
        ocr_min_chars_per_page=ocr_min_chars_per_page,
        ocr_dpi=ocr_dpi,
    )
    chunks = chunk_sections(
        sections,
        max_chars=chunk_max_chars,
        overlap_paragraphs=chunk_overlap_paragraphs,
        default_section_title=default_section_title,
    )
    if not chunks:
        raise KnowledgeParseError("资料中没有可用于检索的文本")
    return chunks
