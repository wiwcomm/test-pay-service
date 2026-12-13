from functools import lru_cache

from pydantic import Field, ValidationInfo, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables / .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    app_name: str = "payments-service"
    log_level: str = "INFO"

    api_key: str = "local-dev-api-key"
    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"

    outbox_poll_interval_seconds: float = Field(default=1.0, gt=0)
    outbox_batch_size: int = Field(default=50, gt=0)
    outbox_publish_timeout_seconds: float = Field(default=10.0, gt=0)

    webhook_timeout_seconds: float = Field(default=5.0, gt=0)
    webhook_max_attempts: int = Field(default=3, ge=1)
    webhook_backoff_seconds: float = Field(default=1.0, ge=0)

    processing_delay_min_seconds: float = Field(default=2.0, ge=0)
    processing_delay_max_seconds: float = Field(default=5.0, ge=0)
    processing_success_rate: float = Field(default=0.9, ge=0, le=1)

    @field_validator("processing_delay_max_seconds")
    @classmethod
    def _validate_delay_range(cls, value: float, info: ValidationInfo) -> float:
        min_value = info.data.get("processing_delay_min_seconds", 0)
        if value < min_value:
            msg = "PROCESSING_DELAY_MAX_SECONDS must be >= PROCESSING_DELAY_MIN_SECONDS"
            raise ValueError(msg)
        return value


@lru_cache
def get_settings() -> Settings:
    return Settings()
