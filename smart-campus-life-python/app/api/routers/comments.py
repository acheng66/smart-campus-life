"""笔记评论接口：读取评论、发布评论和逻辑删除本人评论。"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from app.api.auth import current_user
from app.api.result import fail, ok
from app.db import get_db
from app.models import Blog, BlogComment, User
from app.schemas import BlogCommentCreate, BlogCommentResponse, UserResponse

router = APIRouter(prefix="/blog-comments", tags=["blog comments"])
PAGE_SIZE = 20
NORMAL_STATUS = 0
HIDDEN_STATUS = 2


def serialize_comment(comment: BlogComment, name: str | None, icon: str | None) -> dict:
    response = BlogCommentResponse.model_validate(comment).model_copy(
        update={"name": name, "icon": icon}
    )
    return response.model_dump(by_alias=True)


@router.get("/of/blog")
def comments_for_blog(
    blogId: int,
    current: int = Query(default=1, ge=1),
    db: Session = Depends(get_db),
) -> dict:
    """Return visible comments in chronological order, including replies as a flat list."""
    statement = (
        select(BlogComment, User.nick_name, User.icon)
        .join(User, User.id == BlogComment.user_id)
        .where(BlogComment.blog_id == blogId, BlogComment.status == NORMAL_STATUS)
        .order_by(BlogComment.id.asc())
        .offset((current - 1) * PAGE_SIZE)
        .limit(PAGE_SIZE)
    )
    rows = db.execute(statement).all()
    return ok([serialize_comment(comment, name, icon) for comment, name, icon in rows])


@router.post("")
def create_comment(
    payload: BlogCommentCreate,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    if db.get(Blog, payload.blog_id) is None:
        return fail("笔记不存在")

    parent_id = payload.parent_id
    answer_id = payload.answer_id
    if parent_id:
        parent = db.get(BlogComment, parent_id)
        if parent is None or parent.blog_id != payload.blog_id or parent.status != NORMAL_STATUS:
            return fail("回复的评论不存在")
        # A nested reply is always attached to the top-level discussion thread.
        parent_id = parent.parent_id or parent.id
        if answer_id:
            answer = db.get(BlogComment, answer_id)
            if answer is None or answer.blog_id != payload.blog_id or answer.status != NORMAL_STATUS:
                return fail("被回复的评论不存在")
        else:
            answer_id = parent.id
    else:
        answer_id = 0

    comment = BlogComment(
        user_id=user.id,
        blog_id=payload.blog_id,
        parent_id=parent_id,
        answer_id=answer_id,
        content=payload.content,
        liked=0,
        status=NORMAL_STATUS,
    )
    db.add(comment)
    db.execute(
        update(Blog)
        .where(Blog.id == payload.blog_id)
        .values(comments=func.coalesce(Blog.comments, 0) + 1)
    )
    db.commit()
    db.refresh(comment)
    return ok(comment.id)


@router.delete("/{comment_id}")
def remove_my_comment(
    comment_id: int,
    user: UserResponse = Depends(current_user),
    db: Session = Depends(get_db),
) -> dict:
    comment = db.get(BlogComment, comment_id)
    if comment is None or comment.status != NORMAL_STATUS:
        return fail("评论不存在")
    if comment.user_id != user.id:
        return fail("无权删除该评论")

    comment.status = HIDDEN_STATUS
    db.execute(
        update(Blog)
        .where(Blog.id == comment.blog_id)
        .values(comments=func.greatest(func.coalesce(Blog.comments, 0) - 1, 0))
    )
    db.commit()
    return ok()
