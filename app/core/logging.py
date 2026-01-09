from __future__ import annotations

import logging

from app.core.request_context import invocation_id_var, request_id_var


class RequestContextFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "request_id"):
            record.request_id = request_id_var.get("") or "-"
        if not hasattr(record, "invocation_id"):
            record.invocation_id = invocation_id_var.get("") or "-"
        return True


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s requestId=%(request_id)s invocationId=%(invocation_id)s %(name)s: %(message)s",
    )
    root = logging.getLogger()
    context_filter = RequestContextFilter()
    # Attach to handlers so it applies to *all* loggers (including httpx), not just ours.
    for handler in root.handlers:
        handler.addFilter(context_filter)
