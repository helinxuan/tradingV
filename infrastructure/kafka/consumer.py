"""Kafka 消费者封装"""
from __future__ import annotations

import asyncio
import json
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional

import orjson
import structlog
from aiokafka import AIOKafkaConsumer
from kafka import KafkaConsumer

from configs.base import MessageEnvelope, TradingConfig
from monitoring import Observability

logger = structlog.get_logger()


class AsyncConsumer:
    """异步 Kafka 消费者"""
    
    def __init__(
        self,
        config: TradingConfig,
        topics: List[str],
        group_id: str,
        handler: Callable[[MessageEnvelope], asyncio.Task],
        *,
        observability: Optional[Observability] = None,
    ):
        self.config = config
        self.topics = topics
        self.group_id = f"{config.env.kafka_group_id_prefix}.{group_id}"
        self.handler = handler
        self.consumer: Optional[AIOKafkaConsumer] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self.observability = observability
    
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
                    highwater: Optional[int] = None
                    if self.observability and self.consumer:
                        try:
                            offsets = await self.consumer.end_offsets([topic_partition])
                            highwater = offsets.get(topic_partition)
                        except Exception as exc:  # pragma: no cover - defensive logging
                            logger.warning(
                                "Failed to fetch end offsets",
                                topic=topic_partition.topic,
                                partition=topic_partition.partition,
                                error=str(exc),
                            )
                    for msg in messages:
                        try:
                            # 解析消息信封
                            envelope = self._parse_envelope(msg.value)

                            # 环境过滤
                            if not self._should_process(envelope):
                                continue

                            # 调用处理器
                            context = None
                            if self.observability:
                                context = self.observability.get_context_from_trace_id(envelope.trace_id)

                            span_cm = (
                                self.observability.start_span(
                                    "kafka.consume",
                                    attributes={
                                        "messaging.system": "kafka",
                                        "messaging.source": topic_partition.topic,
                                        "messaging.kafka.partition": topic_partition.partition,
                                        "messaging.operation": "process",
                                    },
                                    context=context,
                                )
                                if self.observability
                                else nullcontext(None)
                            )

                            with span_cm as span:  # type: ignore[attr-defined]
                                if span is not None:
                                    span.set_attribute("messaging.message_offset", msg.offset)
                                    span.set_attribute("messaging.kafka.timestamp", msg.timestamp)

                                await self.handler(envelope)

                            if self.observability:
                                self.observability.record_consumed_message(
                                    topic=topic_partition.topic,
                                    event_time=envelope.event_time,
                                    partition=topic_partition.partition,
                                    offset=msg.offset,
                                    highwater=highwater,
                                    processed_at=datetime.now(timezone.utc),
                                )

                        except Exception as e:
                            if self.observability:
                                self.observability.record_error(error_type="consumer.handler")
                            logger.error("Failed to process message",
                                       topic=topic_partition.topic,
                                       partition=topic_partition.partition,
                                       offset=msg.offset,
                                       error=str(e))
                            # 发送到 DLQ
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
            event_time=datetime.fromisoformat(data.get("event_time")),
            ingest_time=datetime.fromisoformat(data.get("ingest_time")),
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
        group_id: str,
        *,
        observability: Optional[Observability] = None,
    ):
        self.config = config
        self.topics = topics
        self.group_id = f"{config.env.kafka_group_id_prefix}.{group_id}"
        self.observability = observability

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

                context = None
                if self.observability:
                    context = self.observability.get_context_from_trace_id(envelope.trace_id)

                span_cm = (
                    self.observability.start_span(
                        "kafka.consume.sync",
                        attributes={
                            "messaging.system": "kafka",
                            "messaging.source": message.topic,
                            "messaging.kafka.partition": message.partition,
                            "messaging.operation": "process",
                        },
                        context=context,
                    )
                    if self.observability
                    else nullcontext(None)
                )

                with span_cm as span:  # type: ignore[attr-defined]
                    if span is not None:
                        span.set_attribute("messaging.message_offset", message.offset)
                        span.set_attribute("messaging.kafka.timestamp", message.timestamp)

                    handler(envelope)

                if self.observability:
                    self.observability.record_consumed_message(
                        topic=message.topic,
                        event_time=envelope.event_time,
                        partition=message.partition,
                        offset=message.offset,
                        highwater=None,
                        processed_at=datetime.now(timezone.utc),
                    )

            except Exception as e:
                if self.observability:
                    self.observability.record_error(error_type="consumer.sync_handler")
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
            event_time=datetime.fromisoformat(data.get("event_time")),
            ingest_time=datetime.fromisoformat(data.get("ingest_time")),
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