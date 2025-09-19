"""Kafka 消费者封装"""
import asyncio
from typing import Any, Callable, Dict, List, Optional
from datetime import datetime
from aiokafka import AIOKafkaConsumer
from kafka import KafkaConsumer
import structlog
import orjson

from configs.base import MessageEnvelope, TradingConfig
from services.common.observability import get_observability

logger = structlog.get_logger()


class AsyncConsumer:
    """异步 Kafka 消费者"""
    
    def __init__(
        self,
        config: TradingConfig,
        topics: List[str],
        group_id: str,
        handler: Callable[[MessageEnvelope], asyncio.Task]
    ):
        self.config = config
        self.topics = topics
        self.group_id = f"{config.env.kafka_group_id_prefix}.{group_id}"
        self.handler = handler
        self.consumer: Optional[AIOKafkaConsumer] = None
        self._running = False
        self._task: Optional[asyncio.Task] = None
        self.observability = get_observability()
    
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
                            # 解析消息信封
                            envelope = self._parse_envelope(msg.value)

                            # 环境过滤
                            if not self._should_process(envelope):
                                continue

                            carrier: Dict[str, str] = {}
                            if envelope.trace_parent:
                                carrier["traceparent"] = envelope.trace_parent
                            if envelope.trace_state:
                                carrier["tracestate"] = envelope.trace_state

                            context = self.observability.extract_trace_context(carrier)
                            attributes = {
                                "kafka.topic": topic_partition.topic,
                                "kafka.partition": topic_partition.partition,
                                "kafka.offset": msg.offset,
                            }

                            with self.observability.start_span(
                                "kafka.consume", context=context, attributes=attributes
                            ):
                                self.observability.record_consume(
                                    topic_partition.topic, envelope.event_time
                                )
                                await self.handler(envelope)

                        except Exception as e:
                            logger.error(
                                "Failed to process message",
                                topic=topic_partition.topic,
                                partition=topic_partition.partition,
                                offset=msg.offset,
                                error=str(e),
                            )
                            # 发送到 DLQ
                            await self._send_to_dlq(msg, str(e))

                # 更新消费者延迟指标
                if self.consumer and records:
                    try:
                        end_offsets = await self.consumer.end_offsets(list(records.keys()))
                        for tp, messages in records.items():
                            if not messages:
                                continue
                            highwater = end_offsets.get(tp)
                            if highwater is None:
                                continue
                            lag = max(highwater - (messages[-1].offset + 1), 0)
                            self.observability.record_consumer_lag(
                                tp.topic, tp.partition, lag
                            )
                    except Exception as exc:
                        logger.warning("Failed to compute consumer lag", error=str(exc))
                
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
            trace_parent=data.get("trace_parent", ""),
            trace_state=data.get("trace_state", ""),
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
        self.observability = get_observability()

    def consume(self, handler: Callable[[MessageEnvelope], None]):
        """消费消息"""
        for message in self.consumer:
            try:
                envelope = self._parse_envelope(message.value)

                if not self._should_process(envelope):
                    continue

                carrier: Dict[str, str] = {}
                if envelope.trace_parent:
                    carrier["traceparent"] = envelope.trace_parent
                if envelope.trace_state:
                    carrier["tracestate"] = envelope.trace_state

                context = self.observability.extract_trace_context(carrier)
                attributes = {
                    "kafka.topic": message.topic,
                    "kafka.partition": message.partition,
                    "kafka.offset": message.offset,
                }

                with self.observability.start_span(
                    "kafka.consume_sync", context=context, attributes=attributes
                ):
                    self.observability.record_consume(message.topic, envelope.event_time)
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
            trace_parent=data.get("trace_parent", ""),
            trace_state=data.get("trace_state", ""),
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
