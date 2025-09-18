"""OpenTelemetry helpers shared by runtime services."""
from __future__ import annotations

import contextvars
import uuid
from contextlib import contextmanager
from typing import Any, Dict, Optional

import structlog
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.trace import Span, SpanKind

try:  # Optional OTLP exporter support
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
except Exception:  # pragma: no cover - optional dependency
    OTLPSpanExporter = None  # type: ignore[assignment]


logger = structlog.get_logger()

_tracer_initialized = contextvars.ContextVar("trading_tracer_initialized", default=False)
_service_name_ctx = contextvars.ContextVar("trading_service_name", default=None)
_current_trace_id: contextvars.ContextVar[Optional[str]] = contextvars.ContextVar(
    "trading_current_trace_id", default=None
)


def init_tracer(
    service_name: str,
    env: str,
    *,
    exporter_endpoint: Optional[str] = None,
) -> trace.Tracer:
    """Initialise the OpenTelemetry tracer provider if needed."""

    if _tracer_initialized.get():
        return trace.get_tracer(service_name)

    resource = Resource.create(
        {
            "service.name": service_name,
            "service.namespace": "tradingV",
            "deployment.environment": env,
        }
    )
    provider = TracerProvider(resource=resource)

    if exporter_endpoint and OTLPSpanExporter is not None:
        exporter = OTLPSpanExporter(endpoint=exporter_endpoint, insecure=True)
        logger.info(
            "Configuring OTLP trace exporter",
            endpoint=exporter_endpoint,
            service=service_name,
            env=env,
        )
    else:
        exporter = ConsoleSpanExporter()
        if exporter_endpoint and OTLPSpanExporter is None:
            logger.warning(
                "OTLP exporter requested but not installed; falling back to console exporter"
            )

    provider.add_span_processor(BatchSpanProcessor(exporter))
    trace.set_tracer_provider(provider)
    _tracer_initialized.set(True)
    _service_name_ctx.set(service_name)
    return trace.get_tracer(service_name)


def get_tracer(service_name: Optional[str] = None) -> trace.Tracer:
    """Return the configured tracer (initialising a default one if required)."""

    name = service_name or _service_name_ctx.get() or "tradingV"
    tracer_provider = trace.get_tracer_provider()
    return tracer_provider.get_tracer(name)


def get_current_trace_id() -> Optional[str]:
    """Return the current trace identifier if one is active."""

    return _current_trace_id.get()


def ensure_trace_id(trace_id: Optional[str] = None) -> str:
    """Ensure a trace identifier is present for downstream propagation."""

    return trace_id or get_current_trace_id() or str(uuid.uuid4())


@contextmanager
def start_span(
    name: str,
    *,
    trace_id: Optional[str] = None,
    attributes: Optional[Dict[str, Any]] = None,
    kind: SpanKind = SpanKind.INTERNAL,
) -> Span:
    """Context manager that creates a child span and propagates trace IDs."""

    tracer = get_tracer()
    with tracer.start_as_current_span(name, kind=kind) as span:
        ctx_token = None
        resolved_trace_id = trace_id or get_current_trace_id()
        if resolved_trace_id:
            ctx_token = _current_trace_id.set(resolved_trace_id)
        else:
            generated_id = f"{span.get_span_context().trace_id:032x}"
            ctx_token = _current_trace_id.set(generated_id)
            resolved_trace_id = generated_id

        span.set_attribute("app.trace_id", resolved_trace_id)
        if attributes:
            for key, value in attributes.items():
                span.set_attribute(key, value)

        try:
            yield span
        finally:
            if ctx_token is not None:
                _current_trace_id.reset(ctx_token)


__all__ = [
    "init_tracer",
    "get_tracer",
    "get_current_trace_id",
    "ensure_trace_id",
    "start_span",
]
