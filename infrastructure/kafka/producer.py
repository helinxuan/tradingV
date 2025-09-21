"""Kafka 生产者封装"""
from __future__ import annotations

import json
import uuid
from contextlib import nullcontext
from datetime import datetime, timezone
from typing import Any, Dict, Optional

import asyncio
import orjson
import structlog
from aiokafka import AIOKafkaProducer
from kafka import KafkaProducer

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.common.trace_id_generator import TraceIdGenerator
from monitoring import Observability

logger = structlog.get_logger()


class AsyncProducer:
    """异步 Kafka 生产者"""
    
    def __init__(self, config: TradingConfig, observability: Optional[Observability] = None):
        self.config = config
        self.producer: Optional[AIOKafkaProducer] = None
        self._lock = asyncio.Lock()
        self.observability = observability
    
    async def start(self):
        """启动生产者"""
        async with self._lock:
            if self.producer is None:
                self.producer = AIOKafkaProducer(
                    bootstrap_servers=self.config.env.kafka_bootstrap_servers,
                    value_serializer=lambda v: orjson.dumps(v),
                    acks='all',
                    enable_idempotence=True
                )
                await self.producer.start()
                logger.info("Kafka producer started", 
                          bootstrap_servers=self.config.env.kafka_bootstrap_servers)
    
    async def stop(self):
        """停止生产者"""
        async with self._lock:
            if self.producer:
                await self.producer.stop()
                self.producer = None
                logger.info("Kafka producer stopped")
    
    async def send_message(
        self,
        topic: str,
        payload: Dict[str, Any],
        key: Optional[str] = None,
        source: Optional[str] = None,
        trace_id: Optional[str] = None
    ) -> None:
        """发送消息"""
        if not self.producer:
            await self.start()

        parent_context = None
        if self.observability and trace_id:
            parent_context = self.observability.get_context_from_trace_id(trace_id)

        span_cm = (
            self.observability.start_span(
                "kafka.produce",
                attributes={
                    "messaging.system": "kafka",
                    "messaging.destination": topic,
                    "messaging.operation": "send",
                },
                context=parent_context,
            )
            if self.observability
            else nullcontext(None)
        )

        with span_cm as span:  # type: ignore[attr-defined]
            current_trace_id = None
            if self.observability:
                current_trace_id, _ = self.observability.current_trace_and_span_id()

            envelope_trace_id = (
                trace_id or 
                current_trace_id or 
                TraceIdGenerator.generate_service_trace_id(source or self.config.service.name)
            )

            envelope = MessageEnvelope(
                trace_id=envelope_trace_id,
                env=self.config.env.env,
                source=source or self.config.service.name,
                payload=payload,
            )

            if span is not None:
                span.set_attribute("messaging.message_id", envelope.trace_id)
                span.set_attribute("messaging.kafka.topic", topic)

            try:
                await self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                    key=key.encode() if key else None,
                )

                logger.debug(
                    "Message sent",
                    topic=topic,
                    trace_id=envelope.trace_id,
                    key=key,
                )

                if self.observability:
                    self.observability.record_produced_message(
                        topic=topic,
                        event_time=envelope.event_time,
                        processed_at=datetime.now(timezone.utc),
                    )
            except Exception as e:
                if self.observability:
                    self.observability.record_error(error_type="producer.send")
                logger.error(
                    "Failed to send message",
                    topic=topic,
                    trace_id=envelope.trace_id,
                    error=str(e),
                )
                raise
    
    async def send_batch(
        self,
        topic: str,
        messages: list[Dict[str, Any]],
        source: Optional[str] = None
    ) -> None:
        """批量发送消息"""
        if not self.producer:
            await self.start()

        batch_trace_id = uuid.uuid4().hex
        span_cm = (
            self.observability.start_span(
                "kafka.produce_batch",
                attributes={
                    "messaging.system": "kafka",
                    "messaging.destination": topic,
                    "messaging.operation": "send_batch",
                    "messaging.batch_size": len(messages),
                },
            )
            if self.observability
            else nullcontext(None)
        )

        try:
            with span_cm as span:  # type: ignore[attr-defined]
                if span is not None:
                    span.set_attribute("messaging.batch_id", batch_trace_id)

                for msg in messages:
                    message_trace_id = TraceIdGenerator.generate_service_trace_id(source or self.config.service.name)
                    envelope = MessageEnvelope(
                        trace_id=message_trace_id,
                        env=self.config.env.env,
                        source=source or self.config.service.name,
                        payload=msg,
                    )

                    if span is not None:
                        span.add_event(
                            "produce.batch.message",
                            {
                                "messaging.message_id": envelope.trace_id,
                                "messaging.destination": topic,
                            },
                        )

                    await self.producer.send(topic=topic, value=envelope.to_dict())

                    if self.observability:
                        self.observability.record_produced_message(
                            topic=topic,
                            event_time=envelope.event_time,
                            processed_at=datetime.now(timezone.utc),
                        )

            await self.producer.flush()
            logger.info(
                f"Batch sent: {len(messages)} messages",
                topic=topic,
                batch_trace_id=batch_trace_id,
            )
        except Exception as exc:
            if self.observability:
                self.observability.record_error(error_type="producer.send_batch")
            logger.error(
                "Failed to send batch",
                topic=topic,
                batch_trace_id=batch_trace_id,
                error=str(exc),
            )
            raise


class SyncProducer:
    """同步 Kafka 生产者"""

    def __init__(self, config: TradingConfig, observability: Optional[Observability] = None):
        self.config = config
        self.producer = KafkaProducer(
            bootstrap_servers=config.env.kafka_bootstrap_servers.split(','),
            value_serializer=lambda v: orjson.dumps(v),
            compression_type='snappy',
            acks='all',
            enable_idempotence=True,
            max_in_flight_requests_per_connection=5
        )
        self.observability = observability
        logger.info("Sync Kafka producer created")

    def send_message(
        self,
        topic: str,
        payload: Dict[str, Any],
        key: Optional[str] = None,
        source: Optional[str] = None,
        trace_id: Optional[str] = None
    ) -> None:
        """发送消息"""
        parent_context = None
        if self.observability and trace_id:
            parent_context = self.observability.get_context_from_trace_id(trace_id)

        span_cm = (
            self.observability.start_span(
                "kafka.produce.sync",
                attributes={
                    "messaging.system": "kafka",
                    "messaging.destination": topic,
                    "messaging.operation": "send",
                },
                context=parent_context,
            )
            if self.observability
            else nullcontext(None)
        )

        with span_cm as span:  # type: ignore[attr-defined]
            current_trace_id = None
            if self.observability:
                current_trace_id, _ = self.observability.current_trace_and_span_id()

            envelope = MessageEnvelope(
                trace_id=(
                    trace_id or 
                    current_trace_id or 
                    TraceIdGenerator.generate_service_trace_id(source or self.config.service.name)
                ),
                env=self.config.env.env,
                source=source or self.config.service.name,
                payload=payload,
            )

            if span is not None:
                span.set_attribute("messaging.message_id", envelope.trace_id)
                span.set_attribute("messaging.kafka.topic", topic)

            try:
                future = self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                    key=key.encode() if key else None,
                )
                future.get(timeout=10)

                logger.debug(
                    "Sync message sent",
                    topic=topic,
                    trace_id=envelope.trace_id,
                )

                if self.observability:
                    self.observability.record_produced_message(
                        topic=topic,
                        event_time=envelope.event_time,
                        processed_at=datetime.now(timezone.utc),
                    )
            except Exception as e:
                if self.observability:
                    self.observability.record_error(error_type="producer.sync_send")
                logger.error(
                    "Failed to send sync message",
                    topic=topic,
                    error=str(e),
                )
                raise
    
    def close(self):
        """关闭生产者"""
        self.producer.close()
        logger.info("Sync Kafka producer closed")