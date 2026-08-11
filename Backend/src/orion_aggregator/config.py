"""Настройки приложения: читаются из окружения и необязательного файла `.env`."""

from functools import lru_cache
from pathlib import Path

from pydantic import PostgresDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="ORION_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://orion:orion@localhost:55432/orion"
    )
    test_database_url: PostgresDsn = PostgresDsn(
        "postgresql+asyncpg://orion:orion@localhost:55433/orion_test"
    )
    blob_root: Path = Path("var/blobs")
    user_agent: str = "ORION-Aggregator/0.1 (+https://orion.example/bot; abuse@orion.example)"
    http_timeout_s: float = 20.0
    max_response_bytes: int = 10_485_760
    default_host_interval_ms: int = 2000
    task_lease_s: int = 300
    task_max_attempts: int = 5


@lru_cache
def get_settings() -> Settings:
    return Settings()
