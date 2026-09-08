from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


PROJECT_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables or a local .env file."""

    app_name: str = "Smart Campus Life API"
    app_env: str = "development"
    database_url: str = (
        "mysql+pymysql://root:change-me@localhost:3306/smart_campus_life?charset=utf8mb4"
    )
    redis_url: str = "redis://localhost:6379/6"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/%2F"
    seckill_retry_delay_seconds: int = 5
    seckill_max_retries: int = 3
    rag_enabled: bool = False
    rag_database_url: str = "postgresql://rag:rag@localhost:5433/smart_campus_rag"
    rag_elasticsearch_url: str = "http://localhost:9200"
    rag_elasticsearch_index: str = "campus_knowledge"
    rag_shop_elasticsearch_index: str = "campus_shops"
    rag_embedding_api_key: str = ""
    rag_embedding_base_url: str = "https://api.siliconflow.cn/v1"
    rag_embedding_model: str = "BAAI/bge-large-zh-v1.5"
    rag_embedding_dimensions: int = 1024
    rag_final_top_k: int = 3
    rag_query_rewrite_enabled: bool = True
    rag_query_rewrite_followups_only: bool = True
    rag_reranker_enabled: bool = True
    rag_reranker_api_key: str = ""
    rag_reranker_base_url: str = "https://api.siliconflow.cn"
    rag_reranker_model: str = "BAAI/bge-reranker-v2-m3"
    rag_outbox_poll_seconds: int = 5
    rag_outbox_max_retries: int = 5
    rag_outbox_processing_timeout_seconds: int = 900
    rag_reconcile_interval_seconds: int = 3600
    rag_shop_sync_interval_seconds: int = 3600
    rag_reconcile_max_documents: int = 2000
    rag_min_rrf_score: float = 0.016
    rag_min_rerank_score: float = 0.25
    knowledge_parse_poll_seconds: int = 2
    knowledge_parse_max_retries: int = 3
    knowledge_parse_processing_timeout_seconds: int = 900
    agent_evaluation_enabled: bool = False
    agent_evaluation_max_trials: int = 20
    upload_dir: str = "./.data/uploads"
    knowledge_upload_dir: str = "./.data/knowledge"
    # Optional Apache Tika endpoint for legacy Office/RTF and parser fallback.
    knowledge_tika_server_url: str = ""
    knowledge_ocr_enabled: bool = True
    knowledge_ocr_languages: str = "chi_sim+eng"
    knowledge_ocr_min_chars_per_page: int = 20
    knowledge_ocr_dpi: int = 200
    knowledge_chunk_max_chars: int = 900
    knowledge_chunk_overlap_paragraphs: int = 1
    rag_card_context_chars: int = 240
    worker_node_id: int = 1
    cors_origins: str = "http://127.0.0.1:5173,http://localhost:5173"
    agent_ai_enabled: bool = False
    deepseek_api_key: str = ""
    deepseek_base_url: str = "https://api.deepseek.com"
    deepseek_model: str = "deepseek-v4-flash"
    agent_intent_model_min_confidence: float = 0.70
    # Optional durable Agent memory. It shares the RAG PostgreSQL instance by default.
    agent_memory_persistence_enabled: bool = False
    agent_memory_database_url: str = "postgresql://rag:rag@localhost:5433/smart_campus_rag"
    agent_memory_schema_name: str = "public"
    agent_memory_initialize_schema: bool = True
    agent_memory_recent_window: int = 16
    agent_memory_context_max_chars: int = 6000
    agent_memory_summary_max_chars: int = 1200
    agent_memory_summary_min_messages: int = 4
    agent_memory_summary_overlap_messages: int = 4
    agent_memory_summary_poll_seconds: int = 3
    agent_memory_summary_max_retries: int = 3
    agent_memory_summary_processing_timeout_seconds: int = 120
    agent_memory_summary_lock_ttl_seconds: int = 90
    agent_memory_summary_lock_renew_seconds: int = 30
    # Optional semantic recall over redacted durable conversation messages.
    agent_memory_vector_enabled: bool = False
    agent_memory_vector_top_k: int = 3
    agent_memory_vector_processing_timeout_seconds: int = 300
    agent_memory_vector_backfill_batch_size: int = 100
    # LLM extraction is optional; validation and regex fallback remain server-side.
    agent_memory_preference_extraction_enabled: bool = True
    agent_memory_preference_min_confidence: float = 0.85
    # Privacy and lifecycle controls for durable Agent data.
    agent_memory_message_retention_days: int = 180
    agent_memory_summary_retention_days: int = 365
    agent_memory_audit_retention_days: int = 365
    agent_memory_cleanup_interval_seconds: int = 3600
    sql_echo: bool = False

    # Resolve relative to the Python project, so root-level and subdirectory commands agree.
    model_config = SettingsConfigDict(env_file=PROJECT_ROOT / ".env", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    return Settings()


def allowed_cors_origins(value: str) -> list[str]:
    """Read a comma-separated allowlist without enabling wildcard credentials."""
    return list(dict.fromkeys(origin.strip() for origin in value.split(",") if origin.strip()))


def project_path(value: str) -> Path:
    """Resolve configured relative storage paths against the Python project directory."""
    path = Path(value)
    return path.resolve() if path.is_absolute() else (PROJECT_ROOT / path).resolve()
