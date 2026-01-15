from __future__ import annotations

from typing import Any, Dict, Optional

from pydantic import BaseModel, Field


class AgentStreamRequest(BaseModel):
    message: str = Field(..., min_length=1, max_length=4000)
    user_id: Optional[str] = Field(default=None, max_length=256)
    session_id: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None


class AgentSessionCreateRequest(BaseModel):
    user_id: Optional[str] = Field(default=None, max_length=256)


class AgentSessionCreateResponse(BaseModel):
    session_id: str
    session_name: str
    operation_name: Optional[str] = None
