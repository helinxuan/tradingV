"""Kafka 消费者封装"""
from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from time import perf_counter
from typing import Any, Callable, Dict, List, Optional, TYPE_CHECKING
from aiokafka import AIOKafkaConsumer
from kafka import KafkaConsumer
import structlog
import orjson

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.observability import start_span

if TYPE_CHECKING:  # pragma: no cover - type checking only
    from infrastructure.observability import MetricsCollector

logger = structlog.get_logger()


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _parse_timestamp(value: Any) -> datetime:
    """Parse timestamps that may be missing timezone information."""

    if isinstance(value, datetime):
        return _ensure_utc(value)

    if isinstance(value, str) and value:
        candidate = value.strip()
        if candidate.endswith("Z"):
            candidate = candidate[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(candidate)
            return _ensure_utc(parsed)
        except ValueError:
            logger.debug("Failed to parse timestamp, falling back to now", value=value)

    return datetime.now(timezone.utc)


class AsyncConsumer:
    """异步 Kafka 消费者"""
    
    def __init__(
        self,
        config: TradingConfig,
        topics: List[str],
        group_id: str,
        handler: Callable[[MessageEnvelope], asyncio.Task],
        *,
        metrics: Optional["MetricsCollector"] = None,
        message_type: str = "message",
    ):
        self.config = config
        self.topics = topics
        self.group_id = f"{config.env.kafka_group_id_prefix}.{group_id}"
        self.handler = handler
        self.consumer: Optional[AIOKafkaConsumer] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self.metrics = metrics
        self.message_type = message_type
    
    async def start(self):
        """启动消费者"""
        self.consumer = AIOKafkaConsumer(
            *self.topics,
            bootstrap_servers=self.config.env.kafka_bootstrap_servers,
            group_id=self.group_id,
            value_deserializer=lambda v: orjson.loads(v),
            auto_offset_reset=self.config.env.kafka_auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            max_poll_records=100
        )
        
        await self.consumer.start()
        self._running = True
        self._task = asyncio.create_task(self._consume_loop())
        
        logger.info("Async consumer started",
                   topics=self.topics,
                   group_id=self.group_id)
    
    async def stop(self):
        """停止消费者"""
        self._running = False
        if self._task:
            await self._task
        if self.consumer:
            await self.consumer.stop()
        logger.info("Async consumer stopped")
    
    async def _consume_loop(self):
        """消费循环"""
        while self._running:
            try:
                # 批量获取消息
                records = await self.consumer.getmany(timeout_ms=1000)
                
                for topic_partition, messages in records.items():
                    for msg in messages:
                        try:
                            envelope = self._parse_envelope(msg.value)

                            if not self._should_process(envelope):
                                continue

                            attributes = {
                                "messaging.system": "kafka",
                                "messaging.destination": topic_partition.topic,
                                "messaging.kafka.partition": topic_partition.partition,
                                "messaging.kafka.offset": msg.offset,
                                "message.type": self.message_type,
                            }

                            with start_span(
                                f"kafka.consume.{self.message_type}",
                                trace_id=envelope.trace_id or None,
                                attributes=attributes,
                            ) as span:
                                start_ts = perf_counter()
                                success = False
                                try:
                                    await self.handler(envelope)
                                    success = True
                                except Exception as handler_exc:
                                    if self.metrics:
                                        self.metrics.record_error(
                                            self.message_type, reason=str(handler_exc)
                                        )
                                    raise
                                finally:
                                    if self.metrics:
                                        duration = perf_counter() - start_ts
                                        if success:
                                            self.metrics.record_throughput(self.message_type)
                                        self.metrics.observe_latency(
                                            f"{self.message_type}_processing", duration
                                        )
                                        now_utc = datetime.now(timezone.utc)

                                        if envelope.event_time:
                                            e2e_latency = (
                                                now_utc - _ensure_utc(envelope.event_time)
                                            ).total_seconds()
                                            self.metrics.observe_latency(
                                                f"{self.message_type}_end_to_end",
                                                e2e_latency,
                                            )
                                            if span is not None:
                                                span.set_attribute(
                                                    "processing.end_to_end", e2e_latency
                                                )

                                        if envelope.ingest_time:
                                            lag_seconds = (
                                                now_utc - _ensure_utc(envelope.ingest_time)
                                            ).total_seconds()
                                            self.metrics.record_consumer_lag(
                                                topic_partition.topic,
                                                topic_partition.partition,
                                                lag_seconds,
                                            )
                                            if span is not None:
                                                span.set_attribute(
                                                    "messaging.kafka.consumer_lag",
                                                    lag_seconds,
                                                )

                                        if span is not None:
                                            span.set_attribute(
                                                "processing.duration", duration
                                            )
                                            span.set_attribute("processing.success", success)

                        except Exception as e:
                            logger.error(
                                "Failed to process message",
                                topic=topic_partition.topic,
                                partition=topic_partition.partition,
                                offset=msg.offset,
                                error=str(e),
                            )
                            await self._send_to_dlq(msg, str(e))
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Consumer loop error", error=str(e))
                await asyncio.sleep(1)
    
    def _parse_envelope(self, data: Dict[str, Any]) -> MessageEnvelope:
        """解析消息信封"""
        return MessageEnvelope(
            schema_ver=data.get("schema_ver", "1.0.0"),
            trace_id=data.get("trace_id", ""),
            env=data.get("env", "dev"),
            is_replay=data.get("is_replay", False),
            source=data.get("source", ""),
            event_time=_parse_timestamp(data.get("event_time")),
            ingest_time=_parse_timestamp(data.get("ingest_time")),
            payload=data.get("payload", {})
        )
    
    def _should_process(self, envelope: MessageEnvelope) -> bool:
        """判断是否应该处理消息"""
        # 环境过滤
        if envelope.env != self.config.env.env:
            return False
        
        # 回放数据在 live 环境不处理
        if envelope.is_replay and self.config.env.env == "live":
            logger.warning("Replay message rejected in live env",
                         trace_id=envelope.trace_id)
            return False
        
        return True
    
    async def _send_to_dlq(self, message: Any, error: str):
        """发送到死信队列"""
        # TODO: 实现 DLQ 逻辑
        pass


class SyncConsumer:
    """同步 Kafka 消费者"""
    
    def __init__(
        self,
        config: TradingConfig,
        topics: List[str],
        group_id: str
    ):
        self.config = config
        self.topics = topics
        self.group_id = f"{config.env.kafka_group_id_prefix}.{group_id}"
        
        self.consumer = KafkaConsumer(
            *topics,
            bootstrap_servers=config.env.kafka_bootstrap_servers.split(','),
            group_id=self.group_id,
            value_deserializer=lambda v: orjson.loads(v),
            auto_offset_reset=config.env.kafka_auto_offset_reset,
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,
            max_poll_records=100
        )
        
        logger.info("Sync consumer created",
                   topics=topics,
                   group_id=self.group_id)
    
    def consume(self, handler: Callable[[MessageEnvelope], None]):
        """消费消息"""
        for message in self.consumer:
            try:
                envelope = self._parse_envelope(message.value)
                
                if not self._should_process(envelope):
                    continue
                
                handler(envelope)
                
            except Exception as e:
                logger.error("Failed to process sync message",
                           topic=message.topic,
                           partition=message.partition,
                           offset=message.offset,
                           error=str(e))
    
    def _parse_envelope(self, data: Dict[str, Any]) -> MessageEnvelope:
        """解析消息信封"""
        return MessageEnvelope(
            schema_ver=data.get("schema_ver", "1.0.0"),
            trace_id=data.get("trace_id", ""),
            env=data.get("env", "dev"),
            is_replay=data.get("is_replay", False),
            source=data.get("source", ""),
            event_time=_parse_timestamp(data.get("event_time")),
            ingest_time=_parse_timestamp(data.get("ingest_time")),
            payload=data.get("payload", {})
        )
    
    def _should_process(self, envelope: MessageEnvelope) -> bool:
        """判断是否应该处理消息"""
        if envelope.env != self.config.env.env:
            return False
        
        if envelope.is_replay and self.config.env.env == "live":
            return False
        
        return True
    
    def close(self):
        """关闭消费者"""
        self.consumer.close()
        logger.info("Sync consumer closed")
