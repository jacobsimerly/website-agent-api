from __future__ import annotations

import time
from dataclasses import dataclass

import anyio


@dataclass
class _TokenCache:
    token: str
    expires_at: float


_id_token_cache: dict[str, _TokenCache] = {}
_access_token_cache: dict[str, _TokenCache] = {}


async def get_google_id_token(audience: str) -> str:
    """Mint a Google OIDC ID token using Application Default Credentials.

    Uses a small in-process cache to avoid minting per request.
    """

    now = time.time()
    cache_key = audience
    cached = _id_token_cache.get(cache_key)
    if cached and cached.expires_at > now + 30:
        return cached.token

    def _mint_sync() -> str:
        from google.auth.transport.requests import Request as GoogleRequest
        from google.oauth2 import id_token

        return id_token.fetch_id_token(GoogleRequest(), audience)

    token = await anyio.to_thread.run_sync(_mint_sync)
    # ID tokens are typically ~1 hour; cache conservatively for 5 minutes.
    _id_token_cache[cache_key] = _TokenCache(token=token, expires_at=now + 300)
    return token


async def get_google_access_token(scopes: list[str] | None = None) -> str:
    """Mint an OAuth access token using Application Default Credentials.

    This is the correct auth type for Google APIs such as Vertex AI / aiplatform.
    """

    now = time.time()
    scopes = scopes or ["https://www.googleapis.com/auth/cloud-platform"]
    cache_key = " ".join(sorted(scopes))
    cached = _access_token_cache.get(cache_key)
    if cached and cached.expires_at > now + 30:
        return cached.token

    def _mint_sync() -> tuple[str, float]:
        import google.auth
        from google.auth.transport.requests import Request as GoogleRequest

        creds, _ = google.auth.default(scopes=scopes)
        creds.refresh(GoogleRequest())
        expiry = getattr(creds, "expiry", None)
        expires_at = time.time() + 300
        if expiry is not None:
            try:
                expires_at = expiry.timestamp()
            except Exception:
                pass
        return creds.token, expires_at

    token, expires_at = await anyio.to_thread.run_sync(_mint_sync)
    _access_token_cache[cache_key] = _TokenCache(token=token, expires_at=expires_at)
    return token
