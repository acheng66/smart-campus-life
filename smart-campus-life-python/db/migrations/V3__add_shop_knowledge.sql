-- 商家知识资料主表。原文件不放在公开 /upload 目录，storage_key 指向私有文件目录。
CREATE TABLE IF NOT EXISTS tb_shop_knowledge_document (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '知识文档ID',
    shop_id BIGINT UNSIGNED NOT NULL COMMENT '所属店铺',
    uploader_id BIGINT UNSIGNED NOT NULL COMMENT '上传用户',
    title VARCHAR(200) NOT NULL COMMENT '资料标题',
    original_name VARCHAR(255) NOT NULL COMMENT '原始文件名',
    storage_key VARCHAR(500) NOT NULL COMMENT '私有存储相对路径',
    mime_type VARCHAR(100) DEFAULT NULL,
    file_size BIGINT UNSIGNED NOT NULL,
    file_hash CHAR(64) NOT NULL COMMENT 'SHA-256，用于店铺内去重',
    version INT UNSIGNED NOT NULL DEFAULT 1,
    status TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '0上传 1解析 2待审核 3已发布 4失败 5已删除 6已拒绝',
    chunk_count INT UNSIGNED NOT NULL DEFAULT 0,
    error_message VARCHAR(500) DEFAULT NULL,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_shop_knowledge_hash (shop_id, file_hash),
    KEY idx_shop_knowledge_status (shop_id, status, update_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商家上传的RAG知识资料';

-- 切片文本是索引重建的事实源；pgvector 和 Elasticsearch 都可由该表恢复。
CREATE TABLE IF NOT EXISTS tb_shop_knowledge_chunk (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    document_id BIGINT UNSIGNED NOT NULL,
    shop_id BIGINT UNSIGNED NOT NULL,
    document_version INT UNSIGNED NOT NULL,
    chunk_no INT UNSIGNED NOT NULL,
    title VARCHAR(200) DEFAULT NULL,
    section_title VARCHAR(200) DEFAULT NULL,
    content MEDIUMTEXT NOT NULL,
    content_hash CHAR(64) NOT NULL,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_shop_knowledge_chunk (document_id, document_version, chunk_no),
    KEY idx_shop_knowledge_chunk_shop (shop_id, document_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商家知识文档切片';

-- 数据库 Outbox：发布事务只写任务，Embedding/ES 调用在事务提交后异步执行并可重试。
CREATE TABLE IF NOT EXISTS tb_knowledge_index_task (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    document_id BIGINT UNSIGNED NOT NULL,
    document_version INT UNSIGNED NOT NULL,
    task_type VARCHAR(20) NOT NULL COMMENT 'UPSERT或DELETE',
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    retry_count INT UNSIGNED NOT NULL DEFAULT 0,
    error_message VARCHAR(500) DEFAULT NULL,
    next_retry_time DATETIME DEFAULT NULL,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    KEY idx_knowledge_task_retry (status, next_retry_time)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='RAG双索引Outbox任务';
