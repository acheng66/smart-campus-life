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
    rag_embedding_api_key: str = ""
    rag_embedding_base_url: str = "https://api.siliconflow.cn/v1"
    rag_embedding_model: str = "BAAI/bge-large-zh-v1.5"
    rag_embedding_dimensions: int = 1024
    rag_final_top_k: int = 3
    rag_query_rewrite_enabled: bool = True
    rag_reranker_enabled: bool = True
    rag_reranker_api_key: str = ""
    rag_reranker_base_url: str = "https://api.siliconflow.cn"
    rag_reranker_model: str = "BAAI/bge-reranker-v2-m3"
    rag_outbox_poll_seconds: int = 5
    rag_outbox_max_retries: int = 5
    agent_evaluation_enabled: bool = False
    agent_evaluation_max_trials: int = 20
    upload_dir: str = "./.data/uploads"
    knowledge_upload_dir: str = "./.data/knowledge"
    worker_node_id: int = 1
    cors_origins: str = "http://127.0.0.1:5173,http://localhost:5173"
    agent_ai_enabled: bool = False
    deepseek_api_key: str = ""
    deepseek_base_url: str = "https://api.deepseek.com"
    deepseek_model: str = "deepseek-v4-flash"
    # Optional durable Agent memory. It shares the RAG PostgreSQL instance by default.
    agent_memory_persistence_enabled: bool = False
    agent_memory_database_url: str = "postgresql://rag:rag@localhost:5433/smart_campus_rag"
    agent_memory_schema_name: str = "public"
    agent_memory_initialize_schema: bool = True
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
