"""将旧版 Redis 点赞记录导入 V7 新增的 MySQL 点赞表。

应在停止旧版点赞写入后从项目根目录执行；脚本可重复运行，不删除 Redis 数据。
"""

from datetime import datetime

from sqlalchemy import func, select

from app.api.auth import redis_client
from app.db import SessionLocal
from app.models import Blog, BlogLike


def main() -> None:
    imported = 0
    for key in redis_client.scan_iter(match="blog:liked:*", count=100):
        blog_id = int(key.rsplit(":", 1)[1])
        members = redis_client.zrange(key, 0, -1, withscores=True)
        with SessionLocal() as db:
            blog = db.scalar(select(Blog).where(Blog.id == blog_id).with_for_update())
            if blog is None:
                continue
            for user_id, timestamp in members:
                if db.get(BlogLike, (blog_id, int(user_id))) is None:
                    db.add(BlogLike(blog_id=blog_id, user_id=int(user_id),
                                    create_time=datetime.fromtimestamp(timestamp / 1000)))
                    imported += 1
            db.flush()
            count = db.scalar(select(func.count()).select_from(BlogLike).where(BlogLike.blog_id == blog_id))
            blog.liked = max(blog.liked or 0, count)
            db.commit()
    print(f"Imported {imported} like memberships")


if __name__ == "__main__":
    main()
