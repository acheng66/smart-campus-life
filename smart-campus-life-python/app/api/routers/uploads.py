"""笔记图片上传接口：验证真实图片类型并校验文件所有权。"""

from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from fastapi import APIRouter, Depends, File, Query, UploadFile
from redis.exceptions import RedisError

from app.api.auth import current_user, redis_client
from app.api.result import fail, ok
from app.core.config import get_settings, project_path
from app.schemas import UserResponse

router = APIRouter(prefix="/upload", tags=["uploads"])
settings = get_settings()
upload_root = project_path(settings.upload_dir)
max_image_bytes = 10 * 1024 * 1024
UPLOAD_OWNER_TTL_SECONDS = 7 * 24 * 60 * 60
UPLOAD_OWNER_KEY = "upload:blog:owner:"


def identify_image(data: bytes) -> str | None:
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if data.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if data.startswith((b"GIF87a", b"GIF89a")):
        return "gif"
    if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return "webp"
    return None


def upload_path(name: str) -> Path | None:
    relative = Path(name.lstrip("/"))
    if not relative.parts or relative.parts[0] != "blogs":
        return None
    candidate = (upload_root / relative).resolve()
    try:
        candidate.relative_to(upload_root / "blogs")
    except ValueError:
        return None
    return candidate


def _owner_key(relative_name: str) -> str:
    return f"{UPLOAD_OWNER_KEY}{relative_name}"


@router.post("/blog")
async def upload_blog_image(
    file: UploadFile = File(...), user: UserResponse = Depends(current_user)
) -> dict:
    data = await file.read(max_image_bytes + 1)
    if len(data) > max_image_bytes:
        return fail("图片不能超过 10 MB")
    extension = identify_image(data)
    if extension is None:
        return fail("仅支持 PNG、JPEG、GIF 或 WebP 图片")

    file_id = uuid4().hex
    digest = sha256(file_id.encode()).hexdigest()
    relative_name = f"/blogs/{digest[0]}/{digest[1]}/{file_id}.{extension}"
    destination = upload_path(relative_name)
    assert destination is not None
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_bytes(data)
    try:
        redis_client.setex(_owner_key(relative_name), UPLOAD_OWNER_TTL_SECONDS, str(user.id))
    except RedisError:
        destination.unlink(missing_ok=True)
        return fail("图片上传服务暂不可用")
    return ok(relative_name)


@router.get("/blog/delete")
def delete_blog_image(
    name: str = Query(), user: UserResponse = Depends(current_user)
) -> dict:
    destination = upload_path(name)
    if destination is None:
        return fail("错误的文件名称")
    try:
        owner_id = redis_client.get(_owner_key(name))
    except RedisError:
        return fail("图片删除服务暂不可用")
    if owner_id is None:
        return fail("图片删除凭证不存在或已过期")
    if owner_id != str(user.id) and user.role != 1:
        return fail("无权删除该图片")
    if destination.exists() and destination.is_file():
        destination.unlink()
    try:
        redis_client.delete(_owner_key(name))
    except RedisError:
        # The file was deleted; an orphaned ownership key expires automatically.
        pass
    return ok()
