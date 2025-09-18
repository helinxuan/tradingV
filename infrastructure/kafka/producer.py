"""Kafka 生产者封装"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional
import asyncio
from aiokafka import AIOKafkaProducer
from kafka import KafkaProducer
import structlog
import orjson

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.observability import ensure_trace_id, start_span

logger = structlog.get_logger()


class AsyncProducer:
    """异步 Kafka 生产者"""
    
    def __init__(self, config: TradingConfig):
        self.config = config
        self.producer: Optional[AIOKafkaProducer] = None
        self._lock = asyncio.Lock()
    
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

        trace_value = ensure_trace_id(trace_id)
        envelope = MessageEnvelope(
            trace_id=trace_value,
            env=self.config.env.env,
            source=source or self.config.service.name,
            payload=payload,
        )

        attributes = {
            "messaging.system": "kafka",
            "messaging.destination": topic,
            "messaging.operation": "produce",
            "message.key": key or "",
        }

        with start_span(
            "kafka.produce", trace_id=trace_value, attributes=attributes
        ) as span:
            try:
                await self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                    key=key.encode() if key else None,
                )

                if span is not None:
                    span.set_attribute("messaging.kafka.produced", True)

                logger.debug(
                    "Message sent",
                    topic=topic,
                    trace_id=envelope.trace_id,
                    key=key,
                )
            except Exception as e:
                if span is not None:
                    span.set_attribute("messaging.kafka.produced", False)
                    span.record_exception(e)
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
        
        batch_trace_id = ensure_trace_id()
        attributes = {
            "messaging.system": "kafka",
            "messaging.destination": topic,
            "messaging.operation": "produce",
            "messaging.batch.size": len(messages),
        }

        with start_span(
            "kafka.produce_batch", trace_id=batch_trace_id, attributes=attributes
        ) as span:
            for msg in messages:
                envelope = MessageEnvelope(
                    trace_id=f"{batch_trace_id}:{uuid.uuid4()}",
                    env=self.config.env.env,
                    source=source or self.config.service.name,
                    payload=msg,
                )

                await self.producer.send(
                    topic=topic,
                    value=envelope.to_dict()
                )

            await self.producer.flush()

            if span is not None:
                span.set_attribute("messaging.kafka.produced", True)

        logger.info(
            f"Batch sent: {len(messages)} messages",
            topic=topic,
            batch_trace_id=batch_trace_id,
        )


class SyncProducer:
    """同步 Kafka 生产者"""
    
    def __init__(self, config: TradingConfig):
        self.config = config
        self.producer = KafkaProducer(
            bootstrap_servers=config.env.kafka_bootstrap_servers.split(','),
            value_serializer=lambda v: orjson.dumps(v),
            compression_type='snappy',
            acks='all',
            enable_idempotence=True,
            max_in_flight_requests_per_connection=5
        )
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
        envelope = MessageEnvelope(
            trace_id=trace_id or str(uuid.uuid4()),
            env=self.config.env.env,
            source=source or self.config.service.name,
            payload=payload
        )
        
        try:
            future = self.producer.send(
                topic=topic,
                value=envelope.to_dict(),
                key=key.encode() if key else None
            )
            # 等待发送完成
            future.get(timeout=10)
            
            logger.debug("Sync message sent",
                       topic=topic,
                       trace_id=envelope.trace_id)
        except Exception as e:
            logger.error("Failed to send sync message",
                       topic=topic,
                       error=str(e))
            raise
    
    def close(self):
        """关闭生产者"""
        self.producer.close()
        logger.info("Sync Kafka producer closed")