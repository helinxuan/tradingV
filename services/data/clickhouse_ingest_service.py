#!/usr/bin/env python3
"""Kafka → ClickHouse 持久化服务（市场&信号数据）。

该服务直接消费 Kafka 中的市场数据与交易信号，
将标准化后的记录批量写入 ClickHouse 核心表，
用于替代 _stg + 物化视图的落地方案。
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence

import structlog

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.clickhouse.client import create_client
from infrastructure.kafka.consumer import AsyncConsumer
from monitoring import Observability, SLOConfig, setup_observability
from services.common import ServiceHealthServer

logger = structlog.get_logger()


class ClickHouseIngestService:
    """Consume Kafka topics and persist normalized rows into ClickHouse."""

    MARKET_COLUMNS: Sequence[str] = (
        "symbol",
        "timestamp",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "vwap",
        "trades_count",
        "env",
        "trace_id",
    )

    SIGNAL_COLUMNS: Sequence[str] = (
        "strategy",
        "symbol",
        "timestamp",
        "signal_type",
        "signal_strength",
        "target_position",
        "model_version",
        "features",
        "scores",
        "trace_id",
        "env",
    )

    def __init__(
        self,
        config: TradingConfig,
        port: int = 8007,
        *,
        observability: Optional[Observability] = None,
    ) -> None:
        self.config = config
        self.port = port
        self.observability = observability

        self.market_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="market",
        )
        strategy_list = self._load_strategy_list()
        self.signal_topics = [
            self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type="signals",
                strategy=strategy.strip(),
            )
            for strategy in strategy_list
        ]

        common_client_kwargs = dict(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_http_port,
            database=config.env.clickhouse_database,
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password,
        )

        self.market_client = create_client(**common_client_kwargs)
        self.signal_client = (
            create_client(**common_client_kwargs)
            if self.signal_topics
            else None
        )

        self.market_consumer: Optional[AsyncConsumer] = None
        self.signal_consumer: Optional[AsyncConsumer] = None

        self.market_rows_written = 0
        self.signal_rows_written = 0
        self.last_error: Optional[str] = None
        self.last_market_event: Optional[datetime] = None
        self.last_signal_event: Optional[datetime] = None

        self.health_server = ServiceHealthServer(self.port, self._health_status)
        self.running = False

        logger.info(
            "ClickHouse ingest service initialized",
            market_topic=self.market_topic,
            signal_topics=self.signal_topics,
        )

    def _load_strategy_list(self) -> List[str]:
        env_value = os.getenv("TRADING_SIGNAL_STRATEGIES")
        if env_value:
            candidates = [item.strip() for item in env_value.split(",") if item.strip()]
            if candidates:
                return candidates
        # 默认使用 momentum 策略
        return [os.getenv("TRADING_STRATEGY", "momentum")]

    async def start(self) -> None:
        """Start Kafka consumers and health endpoint."""

        self.market_consumer = AsyncConsumer(
            self.config,
            [self.market_topic],
            "clickhouse_ingest.market",
            self._handle_market_event,
            observability=self.observability,
        )
        if self.signal_topics:
            self.signal_consumer = AsyncConsumer(
                self.config,
                self.signal_topics,
                "clickhouse_ingest.signals",
                self._handle_signal_event,
                observability=self.observability,
            )

        await asyncio.to_thread(self.market_client.connect)
        if self.signal_client:
            await asyncio.to_thread(self.signal_client.connect)
        await self.market_consumer.start()
        if self.signal_consumer:
            await self.signal_consumer.start()

        await self.health_server.start()
        self.running = True
        logger.info(
            "ClickHouse ingest service started",
            port=self.port,
            market_topic=self.market_topic,
            signal_topics=self.signal_topics,
        )

    async def stop(self) -> None:
        """Stop consumers and release resources."""

        self.running = False
        if self.market_consumer:
            await self.market_consumer.stop()
        if self.signal_consumer:
            await self.signal_consumer.stop()

        await self.health_server.stop()
        self.market_client.disconnect()
        if self.signal_client:
            self.signal_client.disconnect()
        logger.info("ClickHouse ingest service stopped")

    async def _handle_market_event(self, envelope: MessageEnvelope) -> None:
        rows = self._build_market_rows(envelope)
        if not rows:
            return
        try:
            await asyncio.to_thread(
                self.market_client.insert,
                "trading.market_bars_1m_core",
                rows,
                column_names=list(self.MARKET_COLUMNS),
            )
            self.market_rows_written += len(rows)
            self.last_market_event = datetime.now(timezone.utc)
            self.last_error = None
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to insert market rows", error=str(exc))

    async def _handle_signal_event(self, envelope: MessageEnvelope) -> None:
        rows = self._build_signal_rows(envelope)
        if not rows:
            return
        if not self.signal_client:
            logger.warning("Signal client unavailable, skip insert", topics=self.signal_topics)
            return
        try:
            await asyncio.to_thread(
                self.signal_client.insert,
                "trading.signals_core",
                rows,
                column_names=list(self.SIGNAL_COLUMNS),
            )
            self.signal_rows_written += len(rows)
            self.last_signal_event = datetime.now(timezone.utc)
            self.last_error = None
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to insert signal rows", error=str(exc))

    def _build_market_rows(self, envelope: MessageEnvelope) -> List[tuple[Any, ...]]:
        payload = envelope.payload or {}
        bars = payload.get("bars")
        if not isinstance(bars, list):
            return []

        rows: List[tuple[Any, ...]] = []
        for bar in bars:
            if not isinstance(bar, dict):
                continue
            symbol = str(bar.get("symbol", "")).strip()
            if not symbol:
                continue

            timestamp = self._parse_datetime(bar.get("timestamp"), envelope.event_time)
            rows.append(
                (
                    symbol,
                    timestamp,
                    self._safe_float(bar.get("open")),
                    self._safe_float(bar.get("high")),
                    self._safe_float(bar.get("low")),
                    self._safe_float(bar.get("close")),
                    self._safe_int(bar.get("volume")),
                    self._safe_float(bar.get("vwap")),
                    self._safe_int(bar.get("trades_count")),
                    envelope.env,
                    envelope.trace_id,
                )
            )
        return rows

    def _build_signal_rows(self, envelope: MessageEnvelope) -> List[tuple[Any, ...]]:
        payload = envelope.payload or {}
        strategy = str(payload.get("strategy") or os.getenv("TRADING_STRATEGY", "momentum"))
        symbol = str(payload.get("symbol", "")).strip()
        if not symbol:
            return []

        timestamp = self._parse_datetime(payload.get("timestamp"), envelope.event_time)
        signal_type = str(payload.get("signal_type", "hold")).lower()
        signal_strength = self._safe_float(payload.get("signal_strength", payload.get("score")))
        target_position = self._safe_float(payload.get("target_position"))
        model_version = str(
            payload.get("model_version")
            or payload.get("model_name")
            or "unknown"
        )

        features = json.dumps(payload.get("features", {}), ensure_ascii=False)
        scores = json.dumps(self._normalize_signal_scores(payload), ensure_ascii=False)
        trace_id = payload.get("signal_id") or envelope.trace_id

        row = (
            strategy,
            symbol,
            timestamp,
            signal_type,
            signal_strength,
            target_position,
            model_version,
            features,
            scores,
            trace_id,
            envelope.env,
        )
        return [row]

    @staticmethod
    def _normalize_signal_scores(payload: Dict[str, Any]) -> Dict[str, Any]:
        scores: Dict[str, Any] = {}
        payload_scores = payload.get("scores")
        if isinstance(payload_scores, dict):
            scores.update(payload_scores)
        if "score" in payload and "score" not in scores:
            scores["score"] = payload.get("score")
        metadata = payload.get("metadata")
        if isinstance(metadata, dict):
            scores.setdefault("metadata", metadata)
        return scores

    @staticmethod
    def _safe_int(value: Any, default: int = 0) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _safe_float(value: Any, default: float = 0.0) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    @staticmethod
    def _parse_datetime(value: Any, fallback: datetime) -> datetime:
        if isinstance(value, datetime):
            return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        if isinstance(value, str) and value:
            text = value.strip()
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            try:
                parsed = datetime.fromisoformat(text)
                return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
            except ValueError:
                logger.debug("Failed to parse timestamp", value=value)
        return fallback if fallback.tzinfo else fallback.replace(tzinfo=timezone.utc)

    def _health_status(self) -> Dict[str, Any]:
        status = "healthy" if self.running and not self.last_error else "warning"
        if not self.running:
            status = "starting"
        return {
            "service": "clickhouse_ingest",
            "status": status,
            "market_rows": self.market_rows_written,
            "signal_rows": self.signal_rows_written,
            "last_market_event": self._format_dt(self.last_market_event),
            "last_signal_event": self._format_dt(self.last_signal_event),
            "last_error": self.last_error,
        }

    @staticmethod
    def _format_dt(value: Optional[datetime]) -> Optional[str]:
        if not value:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()


async def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka → ClickHouse ingest service")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8007,
        help="HTTP port for health checks (default: 8007)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="Prometheus metrics port (default: http port + 1000)",
    )

    args = parser.parse_args()
    log_level = "DEBUG" if args.verbose else "INFO"

    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "clickhouse_ingest"
    config.service.log_level = log_level

    # 优先使用环境变量指定的端口，避免端口冲突
    metrics_port = (
        args.metrics_port or 
        int(os.getenv("TRADING_CLICKHOUSE_INGEST_METRICS_PORT", "0")) or 
        (args.port + 1000)
    )
    observability = setup_observability(
        service_name=config.service.name,
        environment=config.env.env,
        log_level=log_level,
        metrics_port=metrics_port,
        slo_config=SLOConfig(
            max_end_to_end_latency_seconds=2.0,
            max_consumer_lag_records=10,
        ),
    )

    service: Optional[ClickHouseIngestService] = None

    try:
        service = ClickHouseIngestService(
            config,
            port=args.port,
            observability=observability,
        )
        await service.start()

        logger.info(
            "ClickHouse ingest service running",
            env=args.env,
            port=args.port,
            health_endpoint=f"http://localhost:{args.port}/health",
        )
        if observability.metrics_endpoint:
            logger.info("Prometheus metrics", endpoint=observability.metrics_endpoint)
        if observability.log_path:
            logger.info("Structured log file", path=str(observability.log_path))

        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down ClickHouse ingest service...")
    except Exception as exc:
        if service:
            service.last_error = str(exc)
        logger.error("ClickHouse ingest service error", error=str(exc), exc_info=True)
    finally:
        if service:
            await service.stop()


if __name__ == "__main__":  # pragma: no cover - CLI entry point
    asyncio.run(main())
