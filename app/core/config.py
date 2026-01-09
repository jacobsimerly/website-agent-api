from __future__ import annotations

from functools import lru_cache
from typing import List

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "dev"

    cors_origins: str = ""

    deployed_agent_stream_url: str = ""
    # Deprecated in favor of token minting, but kept for local/dev fallback
    deployed_agent_auth_header: str = ""

    # Upstream auth
    # - "auto": choose based on upstream URL
    #     - aiplatform.googleapis.com -> OAuth access token via ADC (service account on Cloud Run)
    #     - *.run.app -> OIDC ID token via ADC
    # - "access_token": OAuth access token via ADC (for Google APIs like Vertex AI)
    # - "idtoken": mint a Google ID token via ADC and send `Authorization: Bearer <token>`
    # - "static": use DEPLOYED_AGENT_AUTH_HEADER
    # - "none": no auth header
    upstream_auth_mode: str = "auto"
    upstream_id_token_audience: str = ""  # defaults to DEPLOYED_AGENT_STREAM_URL when empty

    # Abuse protection
    max_body_bytes: int = 64_000

    # Rate limiting (in-memory, per-instance)
    rate_limit_enabled: bool = True
    rate_limit_requests: int = 60
    rate_limit_window_seconds: int = 60
    rate_limit_trust_x_forwarded_for: bool = True

    def cors_origins_list(self) -> List[str]:
        if not self.cors_origins:
            return []
        return [origin.strip() for origin in self.cors_origins.split(",") if origin.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
