from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.middleware import InMemoryRateLimitMiddleware, RequestIdMiddleware
from app.routers.agent import router as agent_router
from app.routers.health import router as health_router

settings = get_settings()

configure_logging()

app = FastAPI(title="Sales Agent API")

app.add_middleware(RequestIdMiddleware)
app.add_middleware(InMemoryRateLimitMiddleware, settings=settings)

origins = settings.cors_origins_list()
if origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

app.include_router(health_router)
app.include_router(agent_router)
