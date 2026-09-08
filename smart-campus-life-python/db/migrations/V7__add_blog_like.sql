-- Apply before deploying the new API. Import existing Redis membership with
-- scripts/migrate_blog_likes.py while old API writes are stopped.
CREATE TABLE IF NOT EXISTS tb_blog_like (
    blog_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (blog_id, user_id),
    INDEX idx_blog_like_time (blog_id, create_time, user_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
