"""Shared Prometheus metrics and SLO evaluation utilities."""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Optional

import structlog
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

logger = structlog.get_logger()


@dataclass
class SLOConfig:
    """Service level objective thresholds for runtime monitoring."""

    latency_thresholds: Dict[str, float] = field(
        default_factory=lambda: {
            "signal_processing": 0.5,
            "signal_end_to_end": 2.0,
            "signal_to_order": 1.0,
            "order_dispatch": 0.5,
            "order_ack": 2.0,
            "order_update_latency": 2.0,
            "fill_end_to_end": 5.0,
            "model_inference": 3.0,
            "market_publish": 1.0,
        }
    )
    consumer_lag_threshold_seconds: float = 5.0
    error_rate_alert_threshold: float = 0.02

    def threshold_for(self, metric: str) -> Optional[float]:
        return self.latency_thresholds.get(metric)


@dataclass
class MetricsConfig:
    """Configuration for :class:`MetricsCollector`."""

    service_name: str
    env: str
    slo_config: Optional[SLOConfig] = None


class MetricsCollector:
    """Prometheus collector wrapper with SLO-aware helpers."""

    def __init__(self, config: MetricsConfig):
        self.config = config
        self.slo = config.slo_config or SLOConfig()
        self.registry = CollectorRegistry()

        self._throughput_samples: Dict[str, int] = defaultdict(int)
        self._error_samples: Dict[str, int] = defaultdict(int)
        self._latency_samples: Dict[str, int] = defaultdict(int)
        self._latency_breaches: Dict[str, int] = defaultdict(int)
        self._consumer_lag_samples: int = 0
        self._consumer_lag_breaches: int = 0
        self._last_updated: datetime = datetime.now(timezone.utc)

        label_names = ["service", "env", "message_type"]
        latency_label_names = ["service", "env", "latency_type"]
        consumer_lag_labels = ["service", "env", "topic", "partition"]

        self.throughput_counter = Counter(
            "trading_throughput_total",
            "Total processed messages by type",
            label_names,
            registry=self.registry,
        )
        self.error_counter = Counter(
            "trading_processing_errors_total",
            "Total processing errors by type",
            label_names,
            registry=self.registry,
        )
        self.latency_histogram = Histogram(
            "trading_latency_seconds",
            "Observed latency for critical stages",
            latency_label_names,
            registry=self.registry,
            buckets=(
                0.005,
                0.01,
                0.025,
                0.05,
                0.1,
                0.25,
                0.5,
                1,
                2,
                5,
                10,
                30,
                60,
            ),
        )
        self.consumer_lag_gauge = Gauge(
            "trading_kafka_consumer_lag_seconds",
            "Kafka consumer lag in seconds (derived from ingest timestamps)",
            consumer_lag_labels,
            registry=self.registry,
        )

    def _base_labels(self, message_type: str) -> Dict[str, str]:
        return {
            "service": self.config.service_name,
            "env": self.config.env,
            "message_type": message_type,
        }

    def _latency_labels(self, latency_type: str) -> Dict[str, str]:
        return {
            "service": self.config.service_name,
            "env": self.config.env,
            "latency_type": latency_type,
        }

    def record_throughput(self, message_type: str, amount: int = 1) -> None:
        """Increment throughput counter for the given message type."""

        self.throughput_counter.labels(**self._base_labels(message_type)).inc(amount)
        self._throughput_samples[message_type] += amount
        self._last_updated = datetime.now(timezone.utc)

    def record_error(self, message_type: str, *, reason: Optional[str] = None) -> None:
        """Increment error counter and perform SLO evaluation."""

        self.error_counter.labels(**self._base_labels(message_type)).inc()
        self._error_samples[message_type] += 1
        self._last_updated = datetime.now(timezone.utc)

        total = max(self._throughput_samples.get(message_type, 0), 1)
        error_rate = self._error_samples[message_type] / total
        if error_rate >= self.slo.error_rate_alert_threshold:
            logger.warning(
                "Error rate threshold exceeded",
                service=self.config.service_name,
                env=self.config.env,
                message_type=message_type,
                error_rate=round(error_rate, 4),
                threshold=self.slo.error_rate_alert_threshold,
                errors=self._error_samples[message_type],
                total=self._throughput_samples.get(message_type, 0),
            )

    def observe_latency(self, latency_type: str, latency_seconds: float) -> None:
        """Observe latency for the specified stage and evaluate SLOs."""

        if latency_seconds < 0:
            return

        self.latency_histogram.labels(**self._latency_labels(latency_type)).observe(
            latency_seconds
        )
        self._latency_samples[latency_type] += 1
        self._last_updated = datetime.now(timezone.utc)

        threshold = self.slo.threshold_for(latency_type)
        if threshold is not None and latency_seconds > threshold:
            self._latency_breaches[latency_type] += 1
            logger.warning(
                "Latency SLO breached",
                latency_type=latency_type,
                observed=round(latency_seconds, 4),
                threshold=threshold,
                service=self.config.service_name,
                env=self.config.env,
            )

    def record_consumer_lag(
        self, topic: str, partition: int, lag_seconds: float
    ) -> None:
        """Record Kafka consumer lag and log when it exceeds thresholds."""

        if lag_seconds < 0:
            return

        labels = {
            "service": self.config.service_name,
            "env": self.config.env,
            "topic": topic,
            "partition": str(partition),
        }
        self.consumer_lag_gauge.labels(**labels).set(lag_seconds)
        self._consumer_lag_samples += 1
        self._last_updated = datetime.now(timezone.utc)

        if lag_seconds > self.slo.consumer_lag_threshold_seconds:
            self._consumer_lag_breaches += 1
            logger.warning(
                "Consumer lag threshold exceeded",
                topic=topic,
                partition=partition,
                lag_seconds=round(lag_seconds, 4),
                threshold=self.slo.consumer_lag_threshold_seconds,
                service=self.config.service_name,
                env=self.config.env,
            )

    def snapshot_slo(self) -> Dict[str, Dict[str, float]]:
        """Return a structured snapshot for the /slo endpoint."""

        latency_snapshot = {}
        for latency_type in set(
            list(self._latency_samples.keys())
            + list(self.slo.latency_thresholds.keys())
        ):
            latency_snapshot[latency_type] = {
                "threshold": self.slo.threshold_for(latency_type),
                "breaches": self._latency_breaches.get(latency_type, 0),
                "observations": self._latency_samples.get(latency_type, 0),
            }

        error_snapshot = {}
        for message_type, total in self._throughput_samples.items():
            errors = self._error_samples.get(message_type, 0)
            error_snapshot[message_type] = {
                "errors": errors,
                "total": total,
                "error_rate": errors / total if total else 0.0,
            }

        return {
            "last_updated": self._last_updated.isoformat(),
            "latency": latency_snapshot,
            "consumer_lag": {
                "threshold": self.slo.consumer_lag_threshold_seconds,
                "breaches": self._consumer_lag_breaches,
                "observations": self._consumer_lag_samples,
            },
            "error_rates": error_snapshot,
        }


__all__ = ["MetricsCollector", "MetricsConfig", "SLOConfig"]
