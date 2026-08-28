from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from sqlalchemy import delete, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user
from app.api.result import fail, ok
from app.core.config import get_settings, project_path
from app.db import get_db
from app.models import KnowledgeIndexTask, Shop, ShopKnowledgeChunk, ShopKnowledgeDocument
from app.schemas import UserResponse

router = APIRouter(tags=["knowledge management"])
settings = get_settings()
knowledge_root = project_path(settings.knowledge_upload_dir)
MAX_FILE_BYTES = 10 * 1024 * 1024
ALLOWED_SUFFIXES = {".txt", ".md", ".markdown", ".html", ".htm"}
STATUS_TEXT = {0: "已上传", 1: "解析中", 2: "待审核", 3: "已发布", 4: "解析失败", 5: "已删除", 6: "已拒绝"}


def enqueue_index_task(db: Session, document: ShopKnowledgeDocument, task_type: str) -> None:
    db.add(
        KnowledgeIndexTask(
            document_id=document.id,
            document_version=document.version,
            task_type=task_type,
            status="PENDING",
            retry_count=0,
        )
    )


def can_manage_shop(shop_id: int, user: UserResponse, db: Session) -> str | None:
    shop = db.get(Shop, shop_id)
    if shop is None:
        return "店铺不存在"
    if user.role == 1 or (user.role == 2 and shop.owner_id == user.id):
        return None
    return "无权管理该店铺资料"


def document_dto(document: ShopKnowledgeDocument) -> dict:
    return {
        "id": document.id,
        "shopId": document.shop_id,
        "title": document.title,
        "originalName": document.original_name,
        "mimeType": document.mime_type,
        "fileSize": document.file_size,
        "version": document.version,
        "status": document.status,
        "statusText": STATUS_TEXT.get(document.status, "未知状态"),
        "chunkCount": document.chunk_count,
        "errorMessage": document.error_message,
        "createTime": document.create_time,
        "updateTime": document.update_time,
    }


def split_text(text: str, size: int = 700, overlap: int = 100) -> list[str]:
    text = "\n".join(line.strip() for line in text.splitlines() if line.strip())
    if not text:
        return []
    chunks, start = [], 0
    while start < len(text):
        end = min(len(text), start + size)
        chunks.append(text[start:end])
        if end == len(text):
            break
        start = end - overlap
    return chunks


def stored_file_path(shop_id: int, original_name: str, content: bytes) -> tuple[str, Path]:
    storage_key = f"shop-{shop_id}/{uuid4().hex}{Path(original_name).suffix.lower()}"
    path = (knowledge_root / storage_key).resolve()
    try:
        path.relative_to(knowledge_root)
    except ValueError:
        raise HTTPException(status_code=400, detail="错误的存储路径")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return storage_key, path


@router.post("/shop/manage/{shop_id}/knowledge/documents")
async def upload_document(
    shop_id: int,
    title: str | None = Form(default=None),
    file: UploadFile = File(...),
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    permission_error = can_manage_shop(shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    original_name = Path(file.filename or "knowledge.txt").name
    if Path(original_name).suffix.lower() not in ALLOWED_SUFFIXES:
        return fail("基础版仅支持 TXT、Markdown 或 HTML 资料")
    content = await file.read(MAX_FILE_BYTES + 1)
    if len(content) > MAX_FILE_BYTES:
        return fail("资料不能超过 10 MB")
    file_hash = sha256(content).hexdigest()
    if db.scalar(
        select(ShopKnowledgeDocument.id).where(
            ShopKnowledgeDocument.shop_id == shop_id, ShopKnowledgeDocument.file_hash == file_hash
        )
    ):
        return fail("该店铺已上传过相同资料")
    text = content.decode("utf-8", errors="replace")
    chunks = split_text(text)
    if not chunks:
        return fail("资料中没有可解析的文本")
    storage_key, path = stored_file_path(shop_id, original_name, content)
    try:
        document = ShopKnowledgeDocument(
            shop_id=shop_id,
            uploader_id=user.id,
            title=(title or original_name)[:200],
            original_name=original_name[:255],
            storage_key=storage_key,
            mime_type=file.content_type or "text/plain",
            file_size=len(content),
            file_hash=file_hash,
            version=1,
            status=2,
            chunk_count=len(chunks),
        )
        db.add(document)
        db.flush()
        db.add_all(
            [
                ShopKnowledgeChunk(
                    document_id=document.id,
                    shop_id=shop_id,
                    document_version=1,
                    chunk_no=index,
                    title=document.title,
                    section_title=None,
                    content=chunk,
                    content_hash=sha256(chunk.encode()).hexdigest(),
                )
                for index, chunk in enumerate(chunks)
            ]
        )
        db.commit()
        db.refresh(document)
    except Exception:
        db.rollback()
        path.unlink(missing_ok=True)
        raise
    return ok(document_dto(document))


@router.put("/shop/manage/{shop_id}/knowledge/documents/{document_id}")
async def replace_document(
    shop_id: int,
    document_id: int,
    title: str | None = Form(default=None),
    file: UploadFile = File(...),
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None or document.shop_id != shop_id or document.status == 5:
        return fail("知识资料不存在")
    permission_error = can_manage_shop(shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    original_name = Path(file.filename or "knowledge.txt").name
    if Path(original_name).suffix.lower() not in ALLOWED_SUFFIXES:
        return fail("基础版仅支持 TXT、Markdown 或 HTML 资料")
    content = await file.read(MAX_FILE_BYTES + 1)
    if len(content) > MAX_FILE_BYTES:
        return fail("资料不能超过 10 MB")
    file_hash = sha256(content).hexdigest()
    if file_hash == document.file_hash:
        return fail("新文件内容与当前版本相同")
    duplicate = db.scalar(
        select(ShopKnowledgeDocument.id).where(
            ShopKnowledgeDocument.shop_id == shop_id,
            ShopKnowledgeDocument.file_hash == file_hash,
            ShopKnowledgeDocument.id != document_id,
        )
    )
    if duplicate:
        return fail("该店铺已上传过相同资料")
    chunks = split_text(content.decode("utf-8", errors="replace"))
    if not chunks:
        return fail("资料中没有可解析的文本")
    storage_key, new_path = stored_file_path(shop_id, original_name, content)
    old_path = knowledge_root / document.storage_key
    try:
        # Hide the previously published external index while the replacement awaits review.
        enqueue_index_task(db, document, "DELETE")
        new_version = document.version + 1
        db.execute(delete(ShopKnowledgeChunk).where(ShopKnowledgeChunk.document_id == document_id))
        db.execute(
            update(ShopKnowledgeDocument)
            .where(ShopKnowledgeDocument.id == document_id)
            .values(
                uploader_id=user.id,
                title=(title or document.title)[:200],
                original_name=original_name[:255],
                storage_key=storage_key,
                mime_type=file.content_type or "text/plain",
                file_size=len(content),
                file_hash=file_hash,
                version=new_version,
                status=2,
                chunk_count=len(chunks),
                error_message=None,
            )
        )
        db.add_all(
            [
                ShopKnowledgeChunk(
                    document_id=document_id,
                    shop_id=shop_id,
                    document_version=new_version,
                    chunk_no=index,
                    title=(title or document.title)[:200],
                    section_title=None,
                    content=chunk,
                    content_hash=sha256(chunk.encode()).hexdigest(),
                )
                for index, chunk in enumerate(chunks)
            ]
        )
        db.commit()
        old_path.unlink(missing_ok=True)
        db.refresh(document)
    except Exception:
        db.rollback()
        new_path.unlink(missing_ok=True)
        raise
    return ok(document_dto(document))


@router.get("/shop/manage/{shop_id}/knowledge/documents")
def list_documents(
    shop_id: int, user: UserResponse = Depends(current_user), db: Session = Depends(get_db)
) -> dict:
    permission_error = can_manage_shop(shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    documents = db.scalars(
        select(ShopKnowledgeDocument)
        .where(ShopKnowledgeDocument.shop_id == shop_id, ShopKnowledgeDocument.status != 5)
        .order_by(ShopKnowledgeDocument.create_time.desc())
    ).all()
    return ok([document_dto(document) for document in documents])


@router.delete("/shop/manage/{shop_id}/knowledge/documents/{document_id}")
def delete_document(
    shop_id: int,
    document_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None or document.shop_id != shop_id:
        return fail("知识资料不存在")
    permission_error = can_manage_shop(shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    db.execute(update(ShopKnowledgeDocument).where(ShopKnowledgeDocument.id == document_id).values(status=5))
    enqueue_index_task(db, document, "DELETE")
    db.commit()
    (knowledge_root / document.storage_key).unlink(missing_ok=True)
    return ok()


def require_admin(user: UserResponse = Depends(current_user)) -> UserResponse:
    if user.role != 1:
        raise HTTPException(status_code=403, detail="仅管理员可以访问")
    return user


@router.get("/admin/knowledge/documents/pending")
def pending_documents(_: UserResponse = Depends(require_admin), db: Session = Depends(get_db)) -> dict:
    documents = db.scalars(
        select(ShopKnowledgeDocument)
        .where(ShopKnowledgeDocument.status == 2)
        .order_by(ShopKnowledgeDocument.create_time.asc())
    ).all()
    return ok([document_dto(document) for document in documents])


@router.get("/admin/knowledge/documents/{document_id}")
def document_detail(
    document_id: int, _: UserResponse = Depends(require_admin), db: Session = Depends(get_db)
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None:
        return fail("知识资料不存在")
    chunks = db.scalars(
        select(ShopKnowledgeChunk)
        .where(
            ShopKnowledgeChunk.document_id == document_id,
            ShopKnowledgeChunk.document_version == document.version,
        )
        .order_by(ShopKnowledgeChunk.chunk_no)
        .limit(20)
    ).all()
    return ok({"document": document_dto(document), "chunkPreviews": [chunk.content[:1000] for chunk in chunks]})


@router.post("/admin/knowledge/documents/{document_id}/approve")
def approve_document(
    document_id: int, _: UserResponse = Depends(require_admin), db: Session = Depends(get_db)
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None or document.status != 2:
        return fail("只有待审核资料可以发布")
    db.execute(
        update(ShopKnowledgeDocument).where(ShopKnowledgeDocument.id == document_id).values(status=3, error_message=None)
    )
    enqueue_index_task(db, document, "UPSERT")
    db.commit()
    return ok()


@router.post("/admin/knowledge/documents/{document_id}/reject")
def reject_document(
    document_id: int,
    reason: str | None = Query(default=None),
    _: UserResponse = Depends(require_admin),
    db: Session = Depends(get_db),
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None or document.status != 2:
        return fail("只有待审核资料可以拒绝")
    db.execute(
        update(ShopKnowledgeDocument)
        .where(ShopKnowledgeDocument.id == document_id)
        .values(status=6, error_message=(reason or "审核未通过")[:500])
    )
    enqueue_index_task(db, document, "DELETE")
    db.commit()
    return ok()


@router.post("/admin/knowledge/documents/{document_id}/reindex")
def reindex_document(
    document_id: int, _: UserResponse = Depends(require_admin), db: Session = Depends(get_db)
) -> dict:
    document = db.get(ShopKnowledgeDocument, document_id)
    if document is None or document.status != 3:
        return fail("只有已发布资料可以重新索引")
    enqueue_index_task(db, document, "UPSERT")
    db.commit()
    return ok()
