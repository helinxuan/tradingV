"""Structured logging helpers shared across runtime services."""
from __future__ import annotations

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, Iterable, Optional

import structlog
from structlog.contextvars import bind_contextvars, merge_contextvars

from .tracing import get_current_trace_id

_LOGGER_CONFIGURED = False


def _determine_level(level: str) -> int:
    try:
        return getattr(logging, level.upper())
    except AttributeError:  # pragma: no cover - defensive fallback
        return logging.INFO


def configure_logging(
    service_name: str,
    env: str,
    *,
    level: str = "INFO",
    json_output: bool = True,
    log_dir: Optional[str] = None,
) -> None:
    """Configure structlog with JSON output and trace context propagation."""

    global _LOGGER_CONFIGURED
    log_level = _determine_level(level)

    if _LOGGER_CONFIGURED:
        bind_contextvars(service=service_name, env=env)
        logging.getLogger().setLevel(log_level)
        return

    handlers: Iterable[logging.Handler]
    handlers = []

    if log_dir:
        log_path = Path(log_dir)
        log_path.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            log_path / f"{service_name}.log",
            maxBytes=10_000_000,
            backupCount=5,
            encoding="utf-8",
        )
        file_handler.setFormatter(logging.Formatter("%(message)s"))
        handlers.append(file_handler)

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(logging.Formatter("%(message)s"))
    handlers.append(stream_handler)

    logging.basicConfig(level=log_level, handlers=list(handlers))

    def add_trace_id(_: logging.Logger, __: str, event_dict: Dict[str, Any]) -> Dict[str, Any]:
        trace_id = get_current_trace_id()
        if trace_id:
            event_dict.setdefault("trace_id", trace_id)
        event_dict.setdefault("service", service_name)
        event_dict.setdefault("env", env)
        return event_dict

    processors = [
        merge_contextvars,
        add_trace_id,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.add_log_level,
    ]

    if json_output:
        processors.append(structlog.processors.JSONRenderer())
    else:
        processors.append(structlog.dev.ConsoleRenderer())

    structlog.configure(
        processors=processors,
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    bind_contextvars(service=service_name, env=env)
    _LOGGER_CONFIGURED = True


__all__ = ["configure_logging"]
