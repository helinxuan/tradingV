"""Kafka 生产者封装"""
import uuid
from typing import Any, Dict, Optional
import asyncio
from aiokafka import AIOKafkaProducer
from kafka import KafkaProducer
import structlog
import orjson

from opentelemetry import trace

from configs.base import MessageEnvelope, TradingConfig
from services.common.observability import get_observability

logger = structlog.get_logger()


class AsyncProducer:
    """异步 Kafka 生产者"""
    
    def __init__(self, config: TradingConfig):
        self.config = config
        self.producer: Optional[AIOKafkaProducer] = None
        self._lock = asyncio.Lock()
        self.observability = get_observability()
    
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
        
        attributes = {"kafka.topic": topic}
        if key:
            attributes["kafka.key"] = key

        with self.observability.start_span("kafka.produce", attributes=attributes):
            carrier: Dict[str, str] = {}
            self.observability.inject_trace_context(carrier)
            span_ctx = trace.get_current_span().get_span_context()
            trace_identifier = trace_id or (
                format(span_ctx.trace_id, "032x") if span_ctx and span_ctx.is_valid else str(uuid.uuid4())
            )

            envelope = MessageEnvelope(
                trace_id=trace_identifier,
                trace_parent=carrier.get("traceparent", ""),
                trace_state=carrier.get("tracestate", ""),
                env=self.config.env.env,
                source=source or self.config.service.name,
                payload=payload,
            )

            try:
                await self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                    key=key.encode() if key else None,
                )
                self.observability.record_produce(topic)

                logger.debug(
                    "Message sent",
                    topic=topic,
                    trace_id=envelope.trace_id,
                    key=key,
                )
            except Exception as e:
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
        
        batch_trace_id = str(uuid.uuid4())
        
        with self.observability.start_span("kafka.produce_batch", attributes={"kafka.topic": topic}):
            for msg in messages:
                carrier: Dict[str, str] = {}
                self.observability.inject_trace_context(carrier)
                span_ctx = trace.get_current_span().get_span_context()
                message_trace_id = (
                    format(span_ctx.trace_id, "032x") if span_ctx and span_ctx.is_valid else str(uuid.uuid4())
                )

                envelope = MessageEnvelope(
                    trace_id=f"{batch_trace_id}:{message_trace_id}",
                    trace_parent=carrier.get("traceparent", ""),
                    trace_state=carrier.get("tracestate", ""),
                    env=self.config.env.env,
                    source=source or self.config.service.name,
                    payload=msg,
                )

                await self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                )
                self.observability.record_produce(topic)

            await self.producer.flush()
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
        self.observability = get_observability()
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
        attributes = {"kafka.topic": topic}
        if key:
            attributes["kafka.key"] = key

        with self.observability.start_span("kafka.produce_sync", attributes=attributes):
            carrier: Dict[str, str] = {}
            self.observability.inject_trace_context(carrier)
            span_ctx = trace.get_current_span().get_span_context()
            trace_identifier = trace_id or (
                format(span_ctx.trace_id, "032x") if span_ctx and span_ctx.is_valid else str(uuid.uuid4())
            )

            envelope = MessageEnvelope(
                trace_id=trace_identifier,
                trace_parent=carrier.get("traceparent", ""),
                trace_state=carrier.get("tracestate", ""),
                env=self.config.env.env,
                source=source or self.config.service.name,
                payload=payload,
            )

            try:
                future = self.producer.send(
                    topic=topic,
                    value=envelope.to_dict(),
                    key=key.encode() if key else None,
                )
                # 等待发送完成
                future.get(timeout=10)
                self.observability.record_produce(topic)

                logger.debug("Sync message sent", topic=topic, trace_id=envelope.trace_id)
            except Exception as e:
                logger.error("Failed to send sync message", topic=topic, error=str(e))
                raise
    
    def close(self):
        """关闭生产者"""
        self.producer.close()
        logger.info("Sync Kafka producer closed")
