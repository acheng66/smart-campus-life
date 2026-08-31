"""Input and retrieved-content safeguards for private knowledge ingestion."""

from __future__ import annotations

import re
import zipfile
from io import BytesIO
from pathlib import Path
from typing import Iterable

from app.core.knowledge_parser import ParsedChunk


class KnowledgeSecurityError(ValueError):
    pass


_PROMPT_INJECTION_PATTERNS = (
    r"ignore\s+(all\s+)?(previous|prior|system)\s+(instructions?|prompts?)",
    r"disregard\s+(all\s+)?(previous|prior|system)",
    r"system\s*prompt",
    r"忽略\s*(之前|此前|以上|所有|系统).{0,16}(指令|提示|规则)",
    r"无视\s*(之前|此前|以上|系统).{0,16}(指令|提示|规则)",
    r"越过\s*(安全|权限|限制)",
)


def validate_upload_bytes(content: bytes, filename: str) -> None:
    """Validate actual document bytes; browser MIME values are not trusted."""
    suffix = Path(filename).suffix.lower()
    if not content:
        raise KnowledgeSecurityError("不能上传空资料")
    if suffix == ".pdf" and not content.startswith(b"%PDF-"):
        raise KnowledgeSecurityError("PDF 文件签名不正确")
    if suffix == ".docx":
        if not zipfile.is_zipfile(BytesIO(content)):
            raise KnowledgeSecurityError("DOCX 文件签名不正确")
        with zipfile.ZipFile(BytesIO(content)) as archive:
            entries = archive.infolist()
            uncompressed = sum(item.file_size for item in entries)
            if len(entries) > 2_000 or uncompressed > 50 * 1024 * 1024 or uncompressed > len(content) * 80:
                raise KnowledgeSecurityError("DOCX 压缩内容异常，已拒绝解析")
            names = {item.filename for item in entries}
            if "[Content_Types].xml" not in names or "word/document.xml" not in names:
                raise KnowledgeSecurityError("DOCX 文档结构不完整")
    if suffix == ".doc" and not content.startswith(b"\xd0\xcf\x11\xe0"):
        raise KnowledgeSecurityError("DOC 文件签名不正确")
    if suffix == ".rtf" and not content.lstrip().startswith(b"{\\rtf"):
        raise KnowledgeSecurityError("RTF 文件签名不正确")
    if suffix in {".txt", ".md", ".markdown", ".html", ".htm"}:
        try:
            content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise KnowledgeSecurityError("文本资料必须使用 UTF-8 编码") from exc


def ensure_safe_retrieved_content(chunks: Iterable[ParsedChunk]) -> None:
    """Keep merchant text that looks like model-control instructions out of RAG."""
    text = "\n".join(f"{chunk.section_title or ''}\n{chunk.content}" for chunk in chunks).lower()
    if any(re.search(pattern, text, flags=re.IGNORECASE) for pattern in _PROMPT_INJECTION_PATTERNS):
        raise KnowledgeSecurityError("检测到疑似提示注入内容，资料未进入知识库")
