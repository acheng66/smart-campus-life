"""商家知识资料接口：上传、审核、发布、替换和索引状态管理。"""

from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from sqlalchemy import delete, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user
from app.api.result import fail, ok
from app.core.config import get_settings, project_path
from app.core.knowledge_parser import SUPPORTED_SUFFIXES
from app.core.knowledge_security import KnowledgeSecurityError, validate_upload_bytes
from app.db import get_db
from app.models import KnowledgeIndexTask, KnowledgeParseTask, Shop, ShopKnowledgeChunk, ShopKnowledgeDocument
from app.schemas import UserResponse

router = APIRouter(tags=["knowledge management"])
settings = get_settings()
knowledge_root = project_path(settings.knowledge_upload_dir)
MAX_FILE_BYTES = 10 * 1024 * 1024
STATUS_TEXT = {0: "已上传", 1: "解析中", 2: "待审核", 3: "已发布", 4: "解析失败", 5: "已删除", 6: "已拒绝"}
KNOWLEDGE_KINDS = {"SHOP_KNOWLEDGE", "SHOP_POLICY", "MENU", "VOUCHER_RULE", "ACTIVITY_RULE"}
VOUCHER_TYPES = {"NONE", "NORMAL", "SECKILL"}


def normalize_metadata(kind: str | None, business_id: str | None, voucher_type: str | None) -> tuple[str, str | None, str]:
    normalized_kind = (kind or "SHOP_KNOWLEDGE").strip().upper()
    normalized_voucher_type = (voucher_type or "NONE").strip().upper()
    normalized_business_id = business_id.strip()[:64] if business_id and business_id.strip() else None
    if normalized_kind not in KNOWLEDGE_KINDS:
        raise HTTPException(status_code=400, detail="不支持的知识资料类型")
    if normalized_voucher_type not in VOUCHER_TYPES:
        raise HTTPException(status_code=400, detail="不支持的优惠券类型")
    if normalized_kind != "VOUCHER_RULE" and normalized_voucher_type != "NONE":
        raise HTTPException(status_code=400, detail="仅优惠券规则资料可设置优惠券类型")
    return normalized_kind, normalized_business_id, normalized_voucher_type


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


def enqueue_parse_task(db: Session, document: ShopKnowledgeDocument) -> None:
    db.add(
        KnowledgeParseTask(
            document_id=document.id,
            document_version=document.version,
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
        "kind": document.kind,
        "businessId": document.business_id,
        "voucherType": document.voucher_type,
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
    kind: str | None = Form(default=None),
    business_id: str | None = Form(default=None),
    voucher_type: str | None = Form(default=None),
    file: UploadFile = File(...),
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    permission_error = can_manage_shop(shop_id, user, db)
    if permission_error:
        return fail(permission_error)
    normalized_kind, normalized_business_id, normalized_voucher_type = normalize_metadata(kind, business_id, voucher_type)
    original_name = Path(file.filename or "knowledge.txt").name
    if Path(original_name).suffix.lower() not in SUPPORTED_SUFFIXES:
        return fail("仅支持 TXT、Markdown、HTML、PDF、Word、RTF 等资料")
    content = await file.read(MAX_FILE_BYTES + 1)
    if len(content) > MAX_FILE_BYTES:
        return fail("资料不能超过 10 MB")
    try:
        validate_upload_bytes(content, original_name)
    except KnowledgeSecurityError as exc:
        return fail(str(exc))
    file_hash = sha256(content).hexdigest()
    if db.scalar(
        select(ShopKnowledgeDocument.id).where(
            ShopKnowledgeDocument.shop_id == shop_id, ShopKnowledgeDocument.file_hash == file_hash
        )
    ):
        return fail("该店铺已上传过相同资料")
    storage_key, path = stored_file_path(shop_id, original_name, content)
    try:
        document_title = (title or original_name)[:200]
        document = ShopKnowledgeDocument(
            shop_id=shop_id,
            uploader_id=user.id,
            title=document_title,
            kind=normalized_kind,
            business_id=normalized_business_id,
            voucher_type=normalized_voucher_type,
            original_name=original_name[:255],
            storage_key=storage_key,
            mime_type=file.content_type or "text/plain",
            file_size=len(content),
            file_hash=file_hash,
            version=1,
            status=1,
            chunk_count=0,
        )
        db.add(document)
        db.flush()
        enqueue_parse_task(db, document)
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
    kind: str | None = Form(default=None),
    business_id: str | None = Form(default=None),
    voucher_type: str | None = Form(default=None),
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
    normalized_kind, normalized_business_id, normalized_voucher_type = normalize_metadata(
        kind or document.kind, business_id if business_id is not None else document.business_id,
        voucher_type or document.voucher_type,
    )
    original_name = Path(file.filename or "knowledge.txt").name
    if Path(original_name).suffix.lower() not in SUPPORTED_SUFFIXES:
        return fail("仅支持 TXT、Markdown、HTML、PDF、Word、RTF 等资料")
    content = await file.read(MAX_FILE_BYTES + 1)
    if len(content) > MAX_FILE_BYTES:
        return fail("资料不能超过 10 MB")
    try:
        validate_upload_bytes(content, original_name)
    except KnowledgeSecurityError as exc:
        return fail(str(exc))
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
    storage_key, new_path = stored_file_path(shop_id, original_name, content)
    old_path = knowledge_root / document.storage_key
    try:
        # Hide the previously published external index while the replacement awaits review.
        enqueue_index_task(db, document, "DELETE")
        new_version = document.version + 1
        document_title = (title or document.title)[:200]
        db.execute(delete(ShopKnowledgeChunk).where(ShopKnowledgeChunk.document_id == document_id))
        document.uploader_id = user.id
        document.title = document_title
        document.kind = normalized_kind
        document.business_id = normalized_business_id
        document.voucher_type = normalized_voucher_type
        document.original_name = original_name[:255]
        document.storage_key = storage_key
        document.mime_type = file.content_type or "text/plain"
        document.file_size = len(content)
        document.file_hash = file_hash
        document.version = new_version
        document.status = 1
        document.chunk_count = 0
        document.error_message = None
        db.flush()
        enqueue_parse_task(db, document)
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
