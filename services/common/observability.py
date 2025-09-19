"""Common observability helpers shared across services.

This module implements the observability slice that was still marked as
"reserved" in the system architecture status document.  It provides:

* Structured JSON logging with ``trace_id``/``span_id`` injected so logs can be
  forwarded to Loki/ELK without additional formatting.
* A lightweight Prometheus exporter exposing end-to-end latency, throughput and
  Kafka consumer lag metrics.  These are the inputs for the Grafana dashboards
  and Prometheus alert rules added in ``infrastructure/observability``.
* OpenTelemetry tracing helpers which ensure that the ``trace_id`` inside the
  :class:`~configs.base.MessageEnvelope` stays consistent across producers and
  consumers.
* Basic SLO monitoring which flips dedicated Prometheus gauges and emits
  warnings whenever thresholds are breached, making it trivial to hook Alert
  manager receivers.

All runtime services only need to call :func:`setup_observability` once during
bootstrap.  The Kafka producer/consumer infrastructure classes query the global
manager via :func:`get_observability`, so instrumentation is automatically wired
in after initialisation.
"""

from __future__ import annotations

import contextlib
import logging
import logging.handlers
import os
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, Optional

import structlog
from opentelemetry import context as otel_context
from opentelemetry import propagate, trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.sdk.trace.sampling import TraceIdRatioBased

try:  # optional dependency used when the OTLP exporter package is installed
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter

    _HAS_OTLP = True
except Exception:  # pragma: no cover - environment without OTLP exporter
    OTLPSpanExporter = None  # type: ignore
    _HAS_OTLP = False

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, start_http_server


@dataclass
class PrometheusSettings:
    """Configuration for the embedded Prometheus metrics exporter."""

    enabled: bool = True
    port: int = 9000
    namespace: str = "tradingv"
    latency_buckets: Iterable[float] = field(
        default_factory=lambda: (0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
    )


@dataclass
class TracingSettings:
    """Configuration block for OpenTelemetry tracing."""

    enabled: bool = True
    service_version: str = "1.0.0"
    sample_ratio: float = 1.0
    exporter_endpoint: Optional[str] = None
    exporter_insecure: bool = True


@dataclass
class LoggingSettings:
    """Settings controlling structured logging output."""

    level: str = "INFO"
    json_output: bool = True
    log_dir: Optional[Path] = None
    max_bytes: int = 10 * 1024 * 1024
    backup_count: int = 5


@dataclass
class SLOThresholds:
    """Simple Service Level Objective thresholds for alerting."""

    max_end_to_end_latency_seconds: float = 30.0
    max_consumer_lag: int = 50
    min_throughput_per_minute: int = 10
    evaluation_interval_seconds: int = 60


class ObservabilityManager:
    """Coordinates logging, metrics and tracing for a single service."""

    def __init__(
        self,
        service_name: str,
        environment: str,
        *,
        prometheus: Optional[PrometheusSettings] = None,
        tracing: Optional[TracingSettings] = None,
        logging_settings: Optional[LoggingSettings] = None,
        slo_thresholds: Optional[SLOThresholds] = None,
        extra_labels: Optional[Dict[str, str]] = None,
    ) -> None:
        self.service_name = service_name
        self.environment = environment
        self.prometheus = prometheus or PrometheusSettings()
        self.tracing = tracing or TracingSettings()
        self.logging_settings = logging_settings or LoggingSettings()
        self.slo_thresholds = slo_thresholds
        self.extra_labels = extra_labels or {}

        self._registry = CollectorRegistry()
        self._messages_total: Optional[Counter] = None
        self._latency_histogram: Optional[Histogram] = None
        self._consumer_lag: Optional[Gauge] = None
        self._processing_latency: Optional[Histogram] = None
        self._slo_violation: Optional[Gauge] = None

        self._throughput_events: deque[float] = deque(maxlen=6_000)
        self._latency_samples: deque[tuple[float, float]] = deque(maxlen=6_000)
        self._lag_values: Dict[str, float] = {}
        self._metrics_lock = threading.Lock()
        self._slo_thread: Optional[threading.Thread] = None
        self._shutdown_event = threading.Event()

        self._tracer_provider: Optional[TracerProvider] = None
        self.tracer = trace.get_tracer(service_name)

        self._configure_logging()
        self._configure_metrics()
        self._configure_tracing()
        self._start_slo_monitor()

    # ------------------------------------------------------------------
    # Logging
    # ------------------------------------------------------------------

    def _configure_logging(self) -> None:
        level = getattr(logging, self.logging_settings.level.upper(), logging.INFO)

        handlers: list[logging.Handler] = []
        if self.logging_settings.log_dir:
            self.logging_settings.log_dir.mkdir(parents=True, exist_ok=True)
            logfile = self.logging_settings.log_dir / f"{self.service_name}.log"
            handlers.append(
                logging.handlers.RotatingFileHandler(
                    logfile,
                    maxBytes=self.logging_settings.max_bytes,
                    backupCount=self.logging_settings.backup_count,
                    encoding="utf-8",
                )
            )
        handlers.append(logging.StreamHandler())

        logging.basicConfig(level=level, handlers=handlers, format="%(message)s")

        def add_context(_: structlog.BoundLoggerBase, __: str, event_dict: Dict[str, object]) -> Dict[str, object]:
            event_dict.setdefault("service", self.service_name)
            event_dict.setdefault("environment", self.environment)
            span = trace.get_current_span()
            ctx = span.get_span_context()
            if ctx and ctx.is_valid:
                event_dict.setdefault("trace_id", format(ctx.trace_id, "032x"))
                event_dict.setdefault("span_id", format(ctx.span_id, "016x"))
            event_dict.update({f"label_{k}": v for k, v in self.extra_labels.items()})
            return event_dict

        processors = [
            structlog.contextvars.merge_contextvars,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            add_context,
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
        ]

        if self.logging_settings.json_output:
            processors.append(structlog.processors.JSONRenderer())
        else:  # pragma: no cover - fallback for debugging
            processors.append(structlog.dev.ConsoleRenderer())

        structlog.configure(
            processors=processors,
            context_class=dict,
            logger_factory=structlog.PrintLoggerFactory(),
            cache_logger_on_first_use=True,
        )

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    def _configure_metrics(self) -> None:
        if not self.prometheus.enabled:
            return

        start_http_server(self.prometheus.port, registry=self._registry)

        self._messages_total = Counter(
            f"{self.prometheus.namespace}_messages_total",
            "Number of Kafka messages handled",
            labelnames=["service", "environment", "direction", "topic"],
            registry=self._registry,
        )
        self._latency_histogram = Histogram(
            f"{self.prometheus.namespace}_end_to_end_latency_seconds",
            "End to end message latency",
            labelnames=["service", "environment", "topic"],
            buckets=tuple(self.prometheus.latency_buckets),
            registry=self._registry,
        )
        self._consumer_lag = Gauge(
            f"{self.prometheus.namespace}_consumer_lag",
            "Kafka consumer lag",
            labelnames=["service", "environment", "topic", "partition"],
            registry=self._registry,
        )
        self._processing_latency = Histogram(
            f"{self.prometheus.namespace}_processing_latency_seconds",
            "Latency for internal operations",
            labelnames=["service", "environment", "operation"],
            registry=self._registry,
        )
        self._slo_violation = Gauge(
            f"{self.prometheus.namespace}_slo_violation",
            "Indicator set to 1 when an SLO is breached",
            labelnames=["service", "environment", "slo"],
            registry=self._registry,
        )
        if self._slo_violation:
            for slo_name in ("latency", "throughput", "consumer_lag"):
                self._slo_violation.labels(
                    service=self.service_name,
                    environment=self.environment,
                    slo=slo_name,
                ).set(0)

    def record_produce(self, topic: str) -> None:
        if not self._messages_total:
            return
        self._messages_total.labels(
            service=self.service_name,
            environment=self.environment,
            direction="produce",
            topic=topic,
        ).inc()
        self._register_throughput()

    def record_consume(self, topic: str, event_time: Optional[datetime]) -> None:
        if not self._messages_total:
            return

        self._messages_total.labels(
            service=self.service_name,
            environment=self.environment,
            direction="consume",
            topic=topic,
        ).inc()
        self._register_throughput()

        if event_time and self._latency_histogram:
            if event_time.tzinfo is None:
                event_time = event_time.replace(tzinfo=timezone.utc)
            latency = max((datetime.now(timezone.utc) - event_time).total_seconds(), 0.0)
            self._latency_histogram.labels(
                service=self.service_name,
                environment=self.environment,
                topic=topic,
            ).observe(latency)
            with self._metrics_lock:
                self._latency_samples.append((time.time(), latency))

    def record_consumer_lag(self, topic: str, partition: int, lag: float) -> None:
        if not self._consumer_lag:
            return
        lag = max(lag, 0.0)
        self._consumer_lag.labels(
            service=self.service_name,
            environment=self.environment,
            topic=topic,
            partition=str(partition),
        ).set(lag)
        with self._metrics_lock:
            self._lag_values[f"{topic}:{partition}"] = lag

    def record_operation_latency(self, operation: str, duration_seconds: float) -> None:
        if not self._processing_latency:
            return
        self._processing_latency.labels(
            service=self.service_name,
            environment=self.environment,
            operation=operation,
        ).observe(max(duration_seconds, 0.0))

    # ------------------------------------------------------------------
    # Tracing
    # ------------------------------------------------------------------

    def _configure_tracing(self) -> None:
        if not self.tracing.enabled:
            return

        resource = Resource.create(
            {
                "service.name": self.service_name,
                "service.version": self.tracing.service_version,
                "deployment.environment": self.environment,
            }
        )

        provider = TracerProvider(resource=resource, sampler=TraceIdRatioBased(self.tracing.sample_ratio))
        provider.add_span_processor(BatchSpanProcessor(ConsoleSpanExporter()))

        endpoint = self.tracing.exporter_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
        if endpoint and _HAS_OTLP and OTLPSpanExporter is not None:
            exporter = OTLPSpanExporter(endpoint=endpoint, insecure=self.tracing.exporter_insecure)
            provider.add_span_processor(BatchSpanProcessor(exporter))
        elif endpoint and not _HAS_OTLP:
            structlog.get_logger(__name__).warning(
                "OTLP exporter endpoint configured but opentelemetry-exporter-otlp is not installed",
                endpoint=endpoint,
            )

        trace.set_tracer_provider(provider)
        propagate.set_global_textmap(propagate.get_global_textmap())
        self.tracer = trace.get_tracer(self.service_name)
        self._tracer_provider = provider

    def inject_trace_context(self, carrier: Dict[str, str]) -> None:
        propagate.inject(carrier)

    def extract_trace_context(self, carrier: Dict[str, str]):
        return propagate.extract(carrier)

    def start_span(self, name: str, *, context=None, attributes: Optional[Dict[str, object]] = None):
        return self.tracer.start_as_current_span(name, context=context, attributes=attributes)

    # ------------------------------------------------------------------
    # SLO monitoring
    # ------------------------------------------------------------------

    def _register_throughput(self) -> None:
        with self._metrics_lock:
            self._throughput_events.append(time.time())

    def _start_slo_monitor(self) -> None:
        if not self.slo_thresholds:
            return

        def loop() -> None:
            interval = max(5, int(self.slo_thresholds.evaluation_interval_seconds))
            while not self._shutdown_event.wait(interval):
                self._evaluate_slo()

        self._slo_thread = threading.Thread(target=loop, daemon=True, name="slo-monitor")
        self._slo_thread.start()

    def _evaluate_slo(self) -> None:
        if not self.slo_thresholds:
            return

        now = time.time()
        cutoff = now - 60
        with self._metrics_lock:
            while self._throughput_events and self._throughput_events[0] < cutoff:
                self._throughput_events.popleft()
            throughput = len(self._throughput_events)

            while self._latency_samples and self._latency_samples[0][0] < now - 600:
                self._latency_samples.popleft()
            max_latency = max((lat for _, lat in self._latency_samples), default=0.0)

            max_lag = max(self._lag_values.values(), default=0.0)

        status = {
            "throughput": int(throughput < self.slo_thresholds.min_throughput_per_minute),
            "latency": int(max_latency > self.slo_thresholds.max_end_to_end_latency_seconds),
            "consumer_lag": int(max_lag > self.slo_thresholds.max_consumer_lag),
        }

        if self._slo_violation:
            for slo, breached in status.items():
                self._slo_violation.labels(
                    service=self.service_name,
                    environment=self.environment,
                    slo=slo,
                ).set(breached)

        for slo, breached in status.items():
            if breached:
                structlog.get_logger(__name__).warning(
                    "SLO threshold breached",
                    slo=slo,
                    throughput_per_minute=throughput,
                    max_latency=max_latency,
                    max_consumer_lag=max_lag,
                )

    # ------------------------------------------------------------------
    # Shutdown
    # ------------------------------------------------------------------

    def shutdown(self) -> None:
        self._shutdown_event.set()
        if self._slo_thread and self._slo_thread.is_alive():
            self._slo_thread.join(timeout=5)

        if self._tracer_provider:
            with contextlib.suppress(Exception):  # pragma: no cover - defensive
                self._tracer_provider.shutdown()


class _NoOpObservability:
    """Fallback used when services forget to call ``setup_observability``."""

    def __init__(self) -> None:
        self.service_name = "noop"
        self.environment = "noop"
        self.tracer = trace.get_tracer("noop")

    def record_produce(self, topic: str) -> None:  # pragma: no cover - trivial
        return

    def record_consume(self, topic: str, event_time: Optional[datetime]) -> None:  # pragma: no cover
        return

    def record_consumer_lag(self, topic: str, partition: int, lag: float) -> None:  # pragma: no cover
        return

    def record_operation_latency(self, operation: str, duration_seconds: float) -> None:  # pragma: no cover
        return

    def inject_trace_context(self, carrier: Dict[str, str]) -> None:  # pragma: no cover
        return

    def extract_trace_context(self, carrier: Dict[str, str]):  # pragma: no cover
        return otel_context.get_current()

    def start_span(self, name: str, *, context=None, attributes: Optional[Dict[str, object]] = None):  # pragma: no cover
        return self.tracer.start_as_current_span(name, context=context, attributes=attributes)

    def shutdown(self) -> None:  # pragma: no cover
        return


_GLOBAL_OBSERVABILITY: Optional[ObservabilityManager] = None


def setup_observability(
    service_name: str,
    environment: str,
    *,
    prometheus: Optional[PrometheusSettings] = None,
    tracing: Optional[TracingSettings] = None,
    logging_settings: Optional[LoggingSettings] = None,
    slo_thresholds: Optional[SLOThresholds] = None,
    extra_labels: Optional[Dict[str, str]] = None,
) -> ObservabilityManager:
    """Initialise and store the global observability manager."""

    global _GLOBAL_OBSERVABILITY
    manager = ObservabilityManager(
        service_name,
        environment,
        prometheus=prometheus,
        tracing=tracing,
        logging_settings=logging_settings,
        slo_thresholds=slo_thresholds,
        extra_labels=extra_labels,
    )
    _GLOBAL_OBSERVABILITY = manager
    return manager


def get_observability() -> ObservabilityManager | _NoOpObservability:
    """Return the global manager if configured, otherwise a no-op stub."""

    return _GLOBAL_OBSERVABILITY or _NoOpObservability()


def shutdown_observability() -> None:
    """Shutdown the global observability manager if it exists."""

    global _GLOBAL_OBSERVABILITY
    if _GLOBAL_OBSERVABILITY is not None:
        _GLOBAL_OBSERVABILITY.shutdown()
        _GLOBAL_OBSERVABILITY = None


__all__ = [
    "LoggingSettings",
    "ObservabilityManager",
    "PrometheusSettings",
    "SLOThresholds",
    "TracingSettings",
    "get_observability",
    "setup_observability",
    "shutdown_observability",
]

