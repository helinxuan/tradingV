from __future__ import annotations

import json
import logging
import os
import random
import threading
import time
from collections import defaultdict, deque
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Generator, Optional, Tuple

import structlog
from structlog.contextvars import merge_contextvars
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from opentelemetry import trace
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, ConsoleSpanExporter
from opentelemetry.trace import (
    NonRecordingSpan,
    Span,
    SpanContext,
    TraceFlags,
    TraceState,
    set_span_in_context,
)

logger = structlog.get_logger(__name__)


@dataclass
class SLOConfig:
    """Service level objective thresholds used to raise alerts."""

    max_end_to_end_latency_seconds: float = 5.0
    max_consumer_lag_records: int = 50
    max_error_rate_per_minute: float = 5.0


class CentralizedLogExporter:
    """Persist structured log events into a shared JSON log file."""

    def __init__(self, log_dir: os.PathLike[str] | str, filename: str = "centralized.log"):
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.log_file = self.log_dir / filename
        self._lock = threading.Lock()

    def emit(self, event_dict: Dict[str, Any]) -> None:
        line = json.dumps(event_dict, ensure_ascii=False, default=str)
        with self._lock:
            with self.log_file.open("a", encoding="utf-8") as fp:
                fp.write(line + "\n")

    def path(self) -> Path:
        return self.log_file


class PrometheusMetrics:
    """Prometheus metric registry tailored for trading services."""

    def __init__(self, service_name: str, environment: str, port: Optional[int] = None):
        self.service_name = service_name
        self.environment = environment
        self.port = port
        self._server_started = False

        if port is not None:
            try:
                start_http_server(port)
                self._server_started = True
                logger.info(
                    "Prometheus metrics server started",
                    service=service_name,
                    env=environment,
                    port=port,
                )
            except OSError as exc:  # pragma: no cover - defensive logging
                logger.error(
                    "Failed to start Prometheus metrics server",
                    service=service_name,
                    env=environment,
                    port=port,
                    error=str(exc),
                )

        self.messages_total = Counter(
            "trading_messages_total",
            "Number of Kafka messages processed by the service",
            ["service", "env", "topic", "direction"],
        )
        self.message_latency_seconds = Histogram(
            "trading_message_latency_seconds",
            "End-to-end latency between event time and processing time",
            ["service", "env", "topic"],
            buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60, 120, 300),
        )
        self.consumer_lag_records = Gauge(
            "trading_consumer_lag_records",
            "Kafka consumer lag in records for each topic partition",
            ["service", "env", "topic", "partition"],
        )
        self.service_uptime_seconds = Gauge(
            "trading_service_uptime_seconds",
            "Service uptime reported by observability helpers",
            ["service", "env"],
        )
        self.processing_errors_total = Counter(
            "trading_processing_errors_total",
            "Number of processing errors grouped by type",
            ["service", "env", "type"],
        )
        self.slo_violation_total = Counter(
            "trading_slo_violations_total",
            "Number of SLO threshold breaches",
            ["service", "env", "type"],
        )
        self.throughput_per_minute = Gauge(
            "trading_throughput_per_minute",
            "Rolling one minute throughput per topic and direction",
            ["service", "env", "topic", "direction"],
        )
        self.last_event_timestamp = Gauge(
            "trading_last_event_timestamp",
            "Epoch timestamp of the last processed event",
            ["service", "env", "topic", "direction"],
        )

        # Quant trading account state metrics
        self.quant_equity = Gauge(
            "quant_equity",
            "Account equity in USD",
            ["env", "strategy"],
        )
        self.quant_cash_balance = Gauge(
            "quant_cash_balance",
            "Available cash balance in USD",
            ["env", "strategy"],
        )
        self.quant_gross_exposure = Gauge(
            "quant_gross_exposure",
            "Gross market exposure in USD",
            ["env", "strategy"],
        )
        self.quant_net_exposure = Gauge(
            "quant_net_exposure",
            "Net market exposure in USD",
            ["env", "strategy"],
        )
        self.quant_order_total = Counter(
            "quant_order_total",
            "Total number of orders submitted",
            ["env", "strategy"],
        )
        self.quant_order_reject_total = Counter(
            "quant_order_reject_total",
            "Total number of rejected orders",
            ["env", "strategy"],
        )
        self.quant_order_filled_total = Counter(
            "quant_order_filled_total",
            "Total number of fully or partially filled orders",
            ["env", "strategy"],
        )
        self.quant_risk_block_total = Counter(
            "quant_risk_block_total",
            "Orders blocked by risk rules",
            ["env", "strategy", "rule"],
        )
        self.quant_kill_switch_state = Gauge(
            "quant_kill_switch_state",
            "Kill switch state (0=enabled, 1=disabled)",
            ["env"],
        )

    @property
    def endpoint(self) -> Optional[str]:
        if not self._server_started or self.port is None:
            return None
        return f"http://localhost:{self.port}"  # services run on host network


class Observability:
    """Observability facade combining logging, metrics and tracing."""

    def __init__(
        self,
        service_name: str,
        environment: str,
        *,
        slo_config: Optional[SLOConfig] = None,
    ) -> None:
        self.service_name = service_name
        self.environment = environment
        self.slo_config = slo_config or SLOConfig()
        self._metrics: Optional[PrometheusMetrics] = None
        self._tracer = None
        self._log_exporter: Optional[CentralizedLogExporter] = None
        self._start_time = time.time()
        self._throughput_history: Dict[Tuple[str, str], deque[float]] = defaultdict(deque)
        self._throughput_lock = threading.Lock()

    # ------------------------------------------------------------------
    # Logging
    # ------------------------------------------------------------------
    def configure_logging(self, *, log_level: str = "INFO", log_dir: str | os.PathLike[str] = "logs") -> None:
        logging.basicConfig(level=getattr(logging, log_level.upper(), logging.INFO))
        self._log_exporter = CentralizedLogExporter(log_dir)

        def add_service_context(_: Any, __: str, event_dict: Dict[str, Any]) -> Dict[str, Any]:
            event_dict.setdefault("service", self.service_name)
            event_dict.setdefault("env", self.environment)
            return event_dict

        def add_trace_context(_: Any, __: str, event_dict: Dict[str, Any]) -> Dict[str, Any]:
            trace_id, span_id = self.current_trace_and_span_id()
            if trace_id:
                event_dict.setdefault("trace_id", trace_id)
            if span_id:
                event_dict.setdefault("span_id", span_id)
            return event_dict

        def export_event(_: Any, __: str, event_dict: Dict[str, Any]) -> Dict[str, Any]:
            if self._log_exporter:
                self._log_exporter.emit(event_dict)
            return event_dict

        structlog.configure(
            processors=[
                merge_contextvars,
                add_service_context,
                add_trace_context,
                structlog.processors.add_log_level,
                structlog.processors.TimeStamper(fmt="iso"),
                export_event,
                structlog.processors.JSONRenderer(),
            ],
            context_class=dict,
            logger_factory=structlog.stdlib.LoggerFactory(),
            cache_logger_on_first_use=True,
        )

        log = structlog.get_logger(self.service_name)
        log.info(
            "Structured logging configured",
            service=self.service_name,
            env=self.environment,
            log_path=str(self._log_exporter.path() if self._log_exporter else "<stdout>"),
        )

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------
    def configure_metrics(self, *, port: Optional[int] = None) -> None:
        self._metrics = PrometheusMetrics(self.service_name, self.environment, port)
        if self._metrics:
            self._metrics.service_uptime_seconds.labels(self.service_name, self.environment).set_function(
                lambda: time.time() - self._start_time
            )

    # ------------------------------------------------------------------
    # Tracing
    # ------------------------------------------------------------------
    def configure_tracing(self, *, otlp_endpoint: Optional[str] = None) -> None:
        resource = Resource.create(
            {
                "service.name": self.service_name,
                "service.namespace": "trading-system",
                "service.version": "1.0.0",
                "deployment.environment": self.environment,
            }
        )
        provider = TracerProvider(resource=resource)

        exporter = None
        endpoint = otlp_endpoint or os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
        if endpoint:
            try:
                # Try to import OTLP exporter dynamically
                from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
                exporter = OTLPSpanExporter(endpoint=endpoint)
                logger.info(
                    "Configured OTLP trace exporter",
                    endpoint=endpoint,
                    service=self.service_name,
                )
            except ImportError:
                logger.warning("OTLP exporter not available, install opentelemetry-exporter-otlp")
            except Exception as exc:  # pragma: no cover - defensive logging
                logger.warning("Failed to configure OTLP exporter, falling back to console", error=str(exc))

        if exporter is None:
            exporter = ConsoleSpanExporter()

        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        self._tracer = trace.get_tracer(self.service_name)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    @property
    def metrics(self) -> Optional[PrometheusMetrics]:
        return self._metrics

    @property
    def tracer(self):  # type: ignore[override]
        return self._tracer or trace.get_tracer(self.service_name)

    @property
    def metrics_endpoint(self) -> Optional[str]:
        if not self._metrics:
            return None
        return self._metrics.endpoint

    @property
    def log_path(self) -> Optional[Path]:
        if not self._log_exporter:
            return None
        return self._log_exporter.path()

    def current_trace_and_span_id(self) -> Tuple[Optional[str], Optional[str]]:
        span = trace.get_current_span()
        context = span.get_span_context()
        if not context or context.trace_id == 0:
            return None, None
        trace_id = f"{context.trace_id:032x}"
        span_id = f"{context.span_id:016x}" if context.span_id != 0 else None
        return trace_id, span_id

    def get_context_from_trace_id(self, trace_id: Optional[str]):
        if not trace_id:
            return None
        candidate = trace_id.split(":")[-1].replace("-", "")
        if not candidate:
            return None
        if len(candidate) > 32:
            candidate = candidate[-32:]
        try:
            trace_int = int(candidate, 16)
        except ValueError:
            return None
        if trace_int == 0:
            return None
        span_context = SpanContext(
            trace_id=trace_int,
            span_id=random.getrandbits(64),
            is_remote=True,
            trace_flags=TraceFlags(TraceFlags.SAMPLED),
            trace_state=TraceState(),
        )
        return set_span_in_context(NonRecordingSpan(span_context))

    @contextmanager
    def start_span(
        self,
        name: str,
        *,
        attributes: Optional[Dict[str, Any]] = None,
        context=None,
    ) -> Generator[Optional[Span], None, None]:
        tracer = self.tracer
        if tracer is None:
            yield None
            return
        with tracer.start_as_current_span(name, context=context, attributes=attributes) as span:
            yield span

    # ------------------------------------------------------------------
    # Metrics recorders used by Kafka clients
    # ------------------------------------------------------------------
    def record_produced_message(
        self,
        *,
        topic: str,
        event_time: Optional[datetime] = None,
        processed_at: Optional[datetime] = None,
    ) -> None:
        if not self._metrics:
            return
        processed = processed_at or datetime.now(timezone.utc)
        self._metrics.messages_total.labels(self.service_name, self.environment, topic, "outbound").inc()
        self._metrics.last_event_timestamp.labels(self.service_name, self.environment, topic, "outbound").set(
            processed.timestamp()
        )
        self._update_throughput(topic, "outbound", processed)
        if event_time:
            latency = max((processed - event_time).total_seconds(), 0.0)
            self._metrics.message_latency_seconds.labels(self.service_name, self.environment, topic).observe(latency)
            self._evaluate_latency(latency)

    def record_consumed_message(
        self,
        *,
        topic: str,
        event_time: Optional[datetime],
        partition: Optional[int],
        offset: Optional[int],
        highwater: Optional[int],
        processed_at: Optional[datetime] = None,
    ) -> None:
        if not self._metrics:
            return
        processed = processed_at or datetime.now(timezone.utc)
        self._metrics.messages_total.labels(self.service_name, self.environment, topic, "inbound").inc()
        self._metrics.last_event_timestamp.labels(self.service_name, self.environment, topic, "inbound").set(
            processed.timestamp()
        )
        self._update_throughput(topic, "inbound", processed)
        if event_time:
            latency = max((processed - event_time).total_seconds(), 0.0)
            self._metrics.message_latency_seconds.labels(self.service_name, self.environment, topic).observe(latency)
            self._evaluate_latency(latency)
        if (
            partition is not None
            and highwater is not None
            and offset is not None
            and highwater >= offset
        ):
            lag = max(highwater - offset - 1, 0)
            self._metrics.consumer_lag_records.labels(
                self.service_name,
                self.environment,
                topic,
                str(partition),
            ).set(lag)
            self._evaluate_consumer_lag(lag)

    def record_error(self, *, error_type: str) -> None:
        if not self._metrics:
            return
        self._metrics.processing_errors_total.labels(
            self.service_name,
            self.environment,
            error_type,
        ).inc()
        self._metrics.slo_violation_total.labels(
            self.service_name,
            self.environment,
            f"error:{error_type}",
        ).inc()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _update_throughput(self, topic: str, direction: str, processed_at: datetime) -> None:
        key = (topic, direction)
        with self._throughput_lock:
            history = self._throughput_history[key]
            history.append(processed_at.timestamp())
            cutoff = processed_at.timestamp() - 60
            while history and history[0] < cutoff:
                history.popleft()
            gauge = self._metrics.throughput_per_minute.labels(
                self.service_name, self.environment, topic, direction
            )
            gauge.set(len(history))

    def _evaluate_latency(self, latency: float) -> None:
        if latency <= self.slo_config.max_end_to_end_latency_seconds:
            return
        if not self._metrics:
            return
        self._metrics.slo_violation_total.labels(self.service_name, self.environment, "latency").inc()
        logger.warning(
            "Latency SLO breached",
            service=self.service_name,
            env=self.environment,
            latency=latency,
            slo=self.slo_config.max_end_to_end_latency_seconds,
        )

    def _evaluate_consumer_lag(self, lag: int) -> None:
        if lag <= self.slo_config.max_consumer_lag_records:
            return
        if not self._metrics:
            return
        self._metrics.slo_violation_total.labels(self.service_name, self.environment, "consumer_lag").inc()
        logger.warning(
            "Consumer lag SLO breached",
            service=self.service_name,
            env=self.environment,
            lag=lag,
            slo=self.slo_config.max_consumer_lag_records,
        )


def setup_observability(
    *,
    service_name: str,
    environment: str,
    log_level: str = "INFO",
    metrics_port: Optional[int] = None,
    log_dir: str | os.PathLike[str] = "logs",
    otlp_endpoint: Optional[str] = None,
    slo_config: Optional[SLOConfig] = None,
) -> Observability:
    """Factory helper used by services to bootstrap observability."""

    obs = Observability(service_name, environment, slo_config=slo_config)
    obs.configure_logging(log_level=log_level, log_dir=log_dir)
    obs.configure_metrics(port=metrics_port)
    obs.configure_tracing(otlp_endpoint=otlp_endpoint)
    return obs
