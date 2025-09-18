"""Observability utilities shared across the trading system."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from .logging import configure_logging
from .metrics import MetricsCollector, MetricsConfig, SLOConfig
from .tracing import (
    ensure_trace_id,
    get_current_trace_id,
    init_tracer,
    start_span,
)


@dataclass
class ObservabilityContext:
    """Container that bundles metrics, logging and tracing wiring."""

    service_name: str
    env: str
    metrics: MetricsCollector
    slo: SLOConfig


def setup_observability(
    service_name: str,
    env: str,
    *,
    log_level: str = "INFO",
    json_logs: bool = True,
    log_dir: Optional[str] = None,
    slo_config: Optional[SLOConfig] = None,
    trace_exporter_endpoint: Optional[str] = None,
) -> ObservabilityContext:
    """Configure logging, tracing and metrics for a runtime service."""

    configure_logging(
        service_name,
        env,
        level=log_level,
        json_output=json_logs,
        log_dir=log_dir,
    )
    metrics = MetricsCollector(
        MetricsConfig(service_name=service_name, env=env, slo_config=slo_config)
    )
    init_tracer(service_name, env, exporter_endpoint=trace_exporter_endpoint)
    return ObservabilityContext(
        service_name=service_name,
        env=env,
        metrics=metrics,
        slo=metrics.slo,
    )


__all__ = [
    "ObservabilityContext",
    "SLOConfig",
    "MetricsCollector",
    "setup_observability",
    "start_span",
    "ensure_trace_id",
    "get_current_trace_id",
]
