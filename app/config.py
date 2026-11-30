from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration. Every field can be set with a LEDGER_ prefixed env var."""

    model_config = SettingsConfigDict(env_prefix="LEDGER_", env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://ledger:ledger@localhost:5432/ledger"
    redis_url: str = "redis://localhost:6379/0"
    log_level: str = "INFO"
    db_pool_size: int = Field(default=20, ge=1)
    db_max_overflow: int = Field(default=10, ge=0)

    rate_limit_enabled: bool = True
    rate_limit_capacity: int = Field(default=200, ge=1)
    rate_limit_refill_per_sec: float = Field(default=100.0, gt=0)

    idempotency_ttl_hours: int = Field(default=24, ge=1)

    outbox_partitions: int = Field(default=8, ge=1, le=1024)
    outbox_batch_size: int = Field(default=200, ge=1)
    outbox_poll_interval_ms: int = Field(default=200, ge=10)
    outbox_max_backoff_sec: int = Field(default=60, ge=1)
    # Run the outbox relay inside the API process (for single-service hosting such as a free
    # PaaS tier). Several API workers can all enable it: advisory locks split the partitions.
    embedded_relay: bool = False

    @field_validator("database_url")
    @classmethod
    def use_asyncpg_driver(cls, v: str) -> str:
        """Managed Postgres providers hand out postgres:// or postgresql:// URLs."""
        for prefix in ("postgres://", "postgresql://"):
            if v.startswith(prefix):
                return "postgresql+asyncpg://" + v[len(prefix) :]
        return v


@lru_cache
def get_settings() -> Settings:
    return Settings()
