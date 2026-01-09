from typing import AsyncIterator, Dict, Optional

from urllib.parse import urlparse

import logging
import anyio
import httpx
from fastapi import APIRouter, Depends, HTTPException, Request
from sse_starlette.sse import EventSourceResponse
import json

from app.core.config import Settings, get_settings
from app.core.upstream_auth import get_google_access_token, get_google_id_token
from app.schemas.agent import AgentStreamRequest

router = APIRouter(prefix="/agent", tags=["agent"])

logger = logging.getLogger(__name__)


def _extract_vertex_text(payload: object) -> str:
    """Best-effort extraction of user-visible text from Vertex Reasoning Engine responses."""

    if not isinstance(payload, dict):
        return ""

    # Observed shape:
    # {"content": {"parts": [{"text": "..."}, ...], "role": "model"}, ...}
    content = payload.get("content")
    if isinstance(content, dict):
        parts = content.get("parts")
        if isinstance(parts, list):
            texts: list[str] = []
            for part in parts:
                if isinstance(part, dict) and isinstance(part.get("text"), str):
                    texts.append(part["text"])
            return "".join(texts)

    # Fallbacks: try common keys.
    for key in ("text", "output", "answer", "response"):
        val = payload.get(key)
        if isinstance(val, str):
            return val
    return ""


def _build_upstream_payload(settings: Settings, body: AgentStreamRequest) -> dict:
    """Map our public request shape into what the upstream expects."""

    upstream_url = (settings.deployed_agent_stream_url or "").lower()

    # Vertex AI Agent Engine (Reasoning Engine) streamQuery expects: { "input": <Struct> }
    if "aiplatform.googleapis.com" in upstream_url and ":streamquery" in upstream_url:
        # Deployed ADK Reasoning Engine exposes a callable with keyword-only params.
        # Vertex passes `input` fields as kwargs, so the field names must match.
        # From Vertex logs: AdkApp.stream_query() requires: message, user_id.
        input_obj: dict = {
            "message": body.message,
            # Vertex session state is commonly keyed off a single identifier.
            # Prefer session_id when present so multiple messages share a conversation.
            "user_id": body.session_id or body.user_id or "anonymous",
        }
        # Optional passthrough (only if your deployed callable accepts it).
        # Keep under a nested key to reduce collision risk.
        if body.metadata:
            input_obj["metadata"] = body.metadata
        return {"input": input_obj}

    # Default passthrough for Cloud Run-like upstreams that already accept our schema.
    return body.model_dump(exclude_none=True)

async def _headers(settings: Settings, request: Request) -> Dict[str, str]:
    headers: Dict[str, str] = {
        "Accept": "text/event-stream",
        # Helps some upstreams:
        "Cache-Control": "no-cache, no-transform",
        # Avoid compressed responses that may be buffered by intermediaries.
        "Accept-Encoding": "identity",
    }

    # Correlation IDs
    if getattr(request.state, "request_id", None):
        headers["X-Request-Id"] = request.state.request_id
    if getattr(request.state, "invocation_id", None):
        headers["X-Invocation-Id"] = request.state.invocation_id

    mode = (settings.upstream_auth_mode or "").lower().strip()
    upstream_url = settings.deployed_agent_stream_url or ""
    parsed = urlparse(upstream_url)
    host = (parsed.hostname or "").lower()

    # Avoid logging secrets: never log Authorization header values.
    logger.info(
        "upstream auth mode: configured=%s resolved=%s host=%s",
        (settings.upstream_auth_mode or "").lower().strip() or "(empty)",
        mode or "(empty)",
        host or "(unknown)",
    )
    if mode == "none":
        return headers
    if mode == "static":
        if settings.deployed_agent_auth_header:
            headers["Authorization"] = settings.deployed_agent_auth_header
        return headers

    if mode == "auto":
        if host.endswith("aiplatform.googleapis.com"):
            mode = "access_token"
        elif host.endswith("run.app"):
            mode = "idtoken"
        else:
            mode = "none"

    if mode == "access_token":
        token = await get_google_access_token()
        headers["Authorization"] = f"Bearer {token}"
        return headers

    # Default: mint Google ID token via ADC
    audience = settings.upstream_id_token_audience or settings.deployed_agent_stream_url
    if audience:
        token = await get_google_id_token(audience)
        headers["Authorization"] = f"Bearer {token}"
    return headers

@router.post("/stream")
async def stream_agent(
    body: AgentStreamRequest,
    request: Request,
    settings: Settings = Depends(get_settings),
):
    logger.info(
        "stream request: path=%s client=%s msg_len=%s session_id=%s has_metadata=%s",
        request.url.path,
        request.client.host if request.client else "unknown",
        len(body.message or ""),
        body.session_id or "-",
        bool(body.metadata),
    )
    if not settings.deployed_agent_stream_url:
        # Local/dev convenience so the frontend can be integrated without the upstream deployed agent.
        if (settings.app_env or "").lower() != "prod":
            async def stub_generator() -> AsyncIterator[dict]:
                text = (
                    "(stub) Thanks for your message: "
                    f"'{body.message}'. "
                    "This is a fake streamed response so we can validate the UI wiring."
                )
                for chunk in text.split(" "):
                    if await request.is_disconnected():
                        return
                    yield {"data": chunk + " "}
                    await anyio.sleep(0.06)
                yield {"event": "done", "data": ""}

            return EventSourceResponse(stub_generator())

        raise HTTPException(status_code=500, detail="DEPLOYED_AGENT_STREAM_URL is not configured")

    async def event_generator() -> AsyncIterator[dict]:
        try:
            # Basic abuse protection based on content length
            content_length = request.headers.get("content-length")
            if content_length:
                try:
                    if int(content_length) > settings.max_body_bytes:
                        yield {"event": "error", "data": "Request too large"}
                        return
                except ValueError:
                    pass

            timeout = httpx.Timeout(connect=10.0, read=None, write=30.0, pool=30.0)

            upstream_payload = _build_upstream_payload(settings, body)
            upstream_url = settings.deployed_agent_stream_url
            try:
                input_obj = upstream_payload.get("input") if isinstance(upstream_payload, dict) else None
                input_keys = list(input_obj.keys()) if isinstance(input_obj, dict) else []
                logger.info(
                    "upstream request: url=%s payload_keys=%s input_keys=%s",
                    upstream_url,
                    list(upstream_payload.keys()) if isinstance(upstream_payload, dict) else [type(upstream_payload).__name__],
                    input_keys,
                )
            except Exception:
                # Never break streaming due to logging.
                logger.debug("failed to summarize upstream payload", exc_info=True)

            async with httpx.AsyncClient(timeout=timeout) as client:
                async with client.stream(
                    "POST",
                    upstream_url,
                    json=upstream_payload,
                    headers=await _headers(settings, request),
                ) as resp:
                    logger.info(
                        "upstream opened: status=%s content_type=%s",
                        resp.status_code,
                        resp.headers.get("content-type", "-"),
                    )
                    if resp.status_code >= 400:
                        raw = await resp.aread()
                        msg = raw.decode("utf-8", errors="replace")
                        logger.error(
                            "upstream error: status=%s body=%s",
                            resp.status_code,
                            (msg[:2000] + "…") if len(msg) > 2000 else msg,
                        )
                        # Emit error event rather than throwing mid-stream.
                        hint = ""
                        if (
                            "Reasoning Engine Execution failed" in msg
                            and "Error Details" in msg
                            and msg.rstrip().endswith("Error Details: ")
                        ):
                            hint = (
                                "\n\nThis usually means the Reasoning Engine failed internally. "
                                "Check Cloud Logging: resource type 'Vertex AI Reasoning Engine' and engine id from your URL."
                            )
                        yield {
                            "event": "error",
                            "data": f"Upstream agent error ({resp.status_code}): {msg}{hint}",
                        }
                        return

                    content_type = (resp.headers.get("content-type") or "").lower()

                    # Vertex Reasoning Engine streamQuery commonly returns chunked application/json
                    # even when `?alt=sse` is present. Convert it into SSE for the frontend.
                    if "application/json" in content_type and "text/event-stream" not in content_type:
                        json_decoder = json.JSONDecoder()
                        buffer = ""
                        sent_text = ""
                        saw_any_json = False

                        async for chunk in resp.aiter_text():
                            if await request.is_disconnected():
                                logger.info(
                                    "client disconnected during json stream: sent_len=%s",
                                    len(sent_text),
                                )
                                return
                            if not chunk:
                                continue
                            buffer += chunk

                            while True:
                                if not buffer.strip():
                                    buffer = ""
                                    break

                                start_idx = len(buffer) - len(buffer.lstrip())
                                try:
                                    obj, end_idx = json_decoder.raw_decode(buffer, start_idx)
                                except json.JSONDecodeError:
                                    # Need more bytes
                                    break

                                saw_any_json = True
                                buffer = buffer[end_idx:]

                                # Some upstreams may send arrays of objects.
                                objects = obj if isinstance(obj, list) else [obj]
                                for item in objects:
                                    extracted = _extract_vertex_text(item)
                                    if not extracted:
                                        continue

                                    # If the upstream streams the full-so-far text, emit only the delta.
                                    if sent_text and extracted.startswith(sent_text):
                                        delta = extracted[len(sent_text):]
                                    else:
                                        delta = extracted
                                        sent_text = ""

                                    if delta:
                                        sent_text += delta
                                        yield {"data": delta}

                        # If we couldn't decode any JSON, fallback to a helpful error.
                        if not saw_any_json:
                            preview = buffer.strip()[:2000]
                            yield {"event": "error", "data": f"Upstream returned non-streaming JSON text: {preview}"}
                            yield {"event": "done", "data": ""}
                            return

                        if not sent_text:
                            yield {
                                "event": "error",
                                "data": "Upstream returned JSON but no message text was found.",
                            }

                        yield {"event": "done", "data": ""}
                        return

                    # Parse SSE frames: accumulate lines until blank line.
                    event_name: Optional[str] = None
                    data_lines: list[str] = []
                    buffer = ""

                    bytes_in = 0
                    events_out = 0
                    logged_events = 0

                    async for chunk in resp.aiter_text():
                        if await request.is_disconnected():
                            logger.info(
                                "client disconnected: bytes_in=%s events_out=%s",
                                bytes_in,
                                events_out,
                            )
                            return
                        if not chunk:
                            continue

                        bytes_in += len(chunk)

                        buffer += chunk
                        while "\n" in buffer:
                            line, buffer = buffer.split("\n", 1)
                            line = line.rstrip("\r")

                            # Blank line = dispatch event
                            if line == "":
                                if data_lines:
                                    data = "\n".join(data_lines)
                                    payload = {"data": data}
                                    if event_name:
                                        payload["event"] = event_name
                                    yield payload
                                    events_out += 1
                                    if logged_events < 5:
                                        logger.info(
                                            "sse event out: event=%s data_len=%s",
                                            event_name or "message",
                                            len(data),
                                        )
                                        logged_events += 1
                                # reset
                                event_name = None
                                data_lines = []
                                continue

                            if line.startswith("event:"):
                                event_name = line[len("event:"):].strip()
                            elif line.startswith("data:"):
                                data_lines.append(line[len("data:"):].lstrip())
                            # You can optionally handle: id:, retry:

                    # Flush anything leftover (best-effort)
                    if data_lines:
                        data = "\n".join(data_lines)
                        payload = {"data": data}
                        if event_name:
                            payload["event"] = event_name
                        yield payload
                        events_out += 1

                    logger.info(
                        "stream complete: bytes_in=%s events_out=%s leftover_buffer_len=%s",
                        bytes_in,
                        events_out,
                        len(buffer),
                    )
        except Exception as e:
            # Never crash the SSE response; surface a helpful error event.
            logger.exception("proxy error during stream")
            yield {"event": "error", "data": f"Proxy error: {type(e).__name__}: {e}"}
            return

    return EventSourceResponse(
        event_generator(),
        headers={
            # Encourage streaming through proxies/CDNs.
            "Cache-Control": "no-cache, no-transform",
            # Nginx (and some other proxies) respect this to disable response buffering.
            "X-Accel-Buffering": "no",
        },
    )
