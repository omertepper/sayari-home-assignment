from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseAppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql+asyncpg://sayari:sayari@postgres:5432/sayari"
    kafka_bootstrap: str = "kafka:9092"
    log_level: str = "INFO"
    group_instance_id: str
    max_handler_attempts: int = 5


class ApiSettings(BaseAppSettings):
    pass


class NlpSettings(BaseAppSettings):
    pass


class LlmSettings(BaseAppSettings):
    openai_api_key: str
    openai_model: str = "gpt-4o-mini"
    llm_batch_size: int = 20
    llm_batch_timeout_ms: int = 200
