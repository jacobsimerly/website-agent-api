from __future__ import annotations

import time
import uuid
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Deque, Dict, Optional

from fastapi import HTTPException
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from app.core.config import Settings
from app.core.request_context import invocation_id_var, request_id_var


def _client_ip(request: Request, settings: Settings) -> str:
    if settings.rate_limit_trust_x_forwarded_for:
        xff = request.headers.get("x-forwarded-for")
        if xff:
            return xff.split(",")[0].strip()
    return request.client.host if request.client else "unknown"


class RequestIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        rid = request.headers.get("x-request-id") or str(uuid.uuid4())
        invocation_id = request.headers.get("x-invocation-id") or ""

        token_rid = request_id_var.set(rid)
        token_inv = invocation_id_var.set(invocation_id)
        start = time.perf_counter()

        try:
            response: Response = await call_next(request)
        finally:
            duration_ms = int((time.perf_counter() - start) * 1000)
            request.state.request_id = rid
            request.state.invocation_id = invocation_id
            request.state.duration_ms = duration_ms
            request_id_var.reset(token_rid)
            invocation_id_var.reset(token_inv)

        response.headers["X-Request-Id"] = rid
        if invocation_id:
            response.headers["X-Invocation-Id"] = invocation_id
        return response


@dataclass
class _Window:
    timestamps: Deque[float]


class InMemoryRateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(self, app, settings: Settings):
        super().__init__(app)
        self._enabled = settings.rate_limit_enabled
        self._limit = max(1, settings.rate_limit_requests)
        self._window_s = max(1, settings.rate_limit_window_seconds)
        self._settings = settings
        self._buckets: Dict[str, _Window] = defaultdict(lambda: _Window(deque()))

    async def dispatch(self, request: Request, call_next):
        if not self._enabled:
            return await call_next(request)

        # Don’t rate limit health checks
        if request.url.path == "/healthz":
            return await call_next(request)

        key = _client_ip(request, self._settings)
        now = time.monotonic()
        window_start = now - self._window_s

        bucket = self._buckets[key]
        while bucket.timestamps and bucket.timestamps[0] < window_start:
            bucket.timestamps.popleft()

        if len(bucket.timestamps) >= self._limit:
            raise HTTPException(status_code=429, detail="Too Many Requests")

        bucket.timestamps.append(now)
        return await call_next(request)
