-- Metadata lets RAG apply exact business filters without making CJK full-text search fields noisy.
ALTER TABLE tb_shop_knowledge_document
    ADD COLUMN IF NOT EXISTS kind VARCHAR(32) NOT NULL DEFAULT 'SHOP_KNOWLEDGE' COMMENT '资料业务类型',
    ADD COLUMN IF NOT EXISTS business_id VARCHAR(64) DEFAULT NULL COMMENT '关联的业务实体ID',
    ADD COLUMN IF NOT EXISTS voucher_type VARCHAR(16) NOT NULL DEFAULT 'NONE' COMMENT 'NONE/NORMAL/SECKILL';

CREATE INDEX IF NOT EXISTS idx_knowledge_document_metadata
    ON tb_shop_knowledge_document (shop_id, kind, voucher_type, status);
