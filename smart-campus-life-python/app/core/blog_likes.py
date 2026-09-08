"""Durable like membership and counters share one database transaction."""

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import Blog, BlogLike


def set_like(db: Session, blog_id: int, user_id: int, liked: bool | None) -> bool:
    # Lock before reading membership so concurrent requests see the last commit.
    blog = db.scalar(select(Blog).where(Blog.id == blog_id).with_for_update())
    if blog is None:
        raise ValueError("博客不存在")
    membership = db.get(BlogLike, (blog_id, user_id))
    desired = membership is None if liked is None else liked
    if desired and membership is None:
        db.add(BlogLike(blog_id=blog_id, user_id=user_id))
        blog.liked = (blog.liked or 0) + 1
    elif not desired and membership is not None:
        db.delete(membership)
        blog.liked = max((blog.liked or 0) - 1, 0)
    db.commit()
    return desired
