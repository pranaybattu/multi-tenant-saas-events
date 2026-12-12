"""Typed settings, read once from the environment (and `.env` in local runs)."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, PostgresDsn
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_env: Literal["local", "test", "prod"] = "local"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"

    # Writes always go to the primary. Reads may go to a streaming replica; when unset they
    # use the primary, which is the RFC's starting point (one primary, replica added later).
    write_database_url: PostgresDsn
    read_database_url: PostgresDsn | None = None

    # Per process. Size so that (processes x pool size) fits PgBouncer's server connections.
    db_pool_size: int = Field(default=10, ge=1)
    db_statement_timeout_ms: int = Field(default=2000, ge=100)

    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str = "usage-events"
    kafka_dlq_topic: str = "usage-events-dlq"
    kafka_group_id: str = "usage-ingest"

    # Max records per poll across all partitions; each poll is one DB transaction.
    ingest_batch_size: int = Field(default=1000, ge=1)
    ingest_poll_timeout_ms: int = Field(default=500, ge=0)
    # shard = Kafka partition % rollup_shards, so a whale spread over several partitions
    # upserts different usage_rollup rows instead of queueing on one row lock.
    rollup_shards: int = Field(default=1, ge=1, le=32767)  # usage_rollup.shard is smallint

    @property
    def effective_read_database_url(self) -> PostgresDsn:
        return self.read_database_url or self.write_database_url


@lru_cache
def get_settings() -> Settings:
    """Cached so every caller shares one instance; tests override via `cache_clear()`."""
    return Settings()  # required fields come from the environment
