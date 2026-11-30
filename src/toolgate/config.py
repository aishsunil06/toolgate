"""Process configuration, read once from the environment."""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Everything the service needs that differs between environments."""

    model_config = SettingsConfigDict(env_prefix="TOOLGATE_", env_file=".env")

    database_url: str = "postgresql://toolgate:toolgate@localhost:5433/toolgate"
    redis_url: str = "redis://localhost:6380/0"

    # 32 bytes, hex-encoded. Generate with: python -c
    # "import secrets; print(secrets.token_hex(32))"
    credential_key: str = "0" * 64
    webhook_secret: str = "dev-webhook-secret"

    worker_lease_seconds: int = 30
    worker_batch_size: int = 10
    max_result_bytes: int = 262144

    retry_base_seconds: float = 1.0
    retry_cap_seconds: float = 60.0

    # Rate limiting can be turned off for a provider with no published
    # limit. The benchmark also uses it to measure what the limiter buys.
    enable_rate_limiting: bool = True

    # Off in every real deployment: a gateway that will POST to a private
    # address is an SSRF proxy. On only for local tests, whose webhook
    # receiver is necessarily on loopback.
    allow_private_callbacks: bool = False

    log_level: str = "INFO"

    @property
    def credential_key_bytes(self) -> bytes:
        return bytes.fromhex(self.credential_key)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
