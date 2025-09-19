#!/usr/bin/env python3
"""
权威时钟服务 - 系统时序协调器

功能：
1. 生成全局统一的分钟级时钟信号
2. 水印机制保证数据完整性
3. 优雅期处理网络延迟
4. 市场状态跟踪和事件通知
5. 健康检查和监控指标
"""

import asyncio
import argparse
import signal
import sys
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Set
from pathlib import Path
import pytz
import structlog
from zoneinfo import ZoneInfo
from aiohttp import web
from dataclasses import dataclass, asdict

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, ServiceConfig, EnvConfig
from services.common.observability import (
    LoggingSettings,
    PrometheusSettings,
    SLOThresholds,
    TracingSettings,
    get_observability,
    setup_observability,
    shutdown_observability,
)

logger = structlog.get_logger()


@dataclass
class ClockMetrics:
    """时钟服务指标"""
    total_events_sent: int = 0
    last_event_time: Optional[datetime] = None
    market_status: str = "unknown"
    current_watermark: Optional[datetime] = None
    missed_minutes: int = 0
    error_count: int = 0
    uptime_seconds: float = 0
    subscribers: int = 0


@dataclass
class TradingCalendar:
    """交易日历"""
    # 美股节假日（2024-2025）
    US_HOLIDAYS = {
        # 2024
        datetime(2024, 1, 1).date(),   # New Year's Day
        datetime(2024, 1, 15).date(),  # Martin Luther King Jr. Day
        datetime(2024, 2, 19).date(),  # Presidents Day
        datetime(2024, 3, 29).date(),  # Good Friday
        datetime(2024, 5, 27).date(),  # Memorial Day
        datetime(2024, 6, 19).date(),  # Juneteenth
        datetime(2024, 7, 4).date(),   # Independence Day
        datetime(2024, 9, 2).date(),   # Labor Day
        datetime(2024, 11, 28).date(), # Thanksgiving
        datetime(2024, 12, 25).date(), # Christmas
        
        # 2025
        datetime(2025, 1, 1).date(),   # New Year's Day
        datetime(2025, 1, 20).date(),  # Martin Luther King Jr. Day
        datetime(2025, 2, 17).date(),  # Presidents Day
        datetime(2025, 4, 18).date(),  # Good Friday
        datetime(2025, 5, 26).date(),  # Memorial Day
        datetime(2025, 6, 19).date(),  # Juneteenth
        datetime(2025, 7, 4).date(),   # Independence Day
        datetime(2025, 9, 1).date(),   # Labor Day
        datetime(2025, 11, 27).date(), # Thanksgiving
        datetime(2025, 12, 25).date(), # Christmas
    }
    
    # 半日交易（收盘时间 13:00 ET）
    HALF_DAYS = {
        datetime(2024, 7, 3).date(),   # Day before Independence Day
        datetime(2024, 11, 29).date(), # Day after Thanksgiving
        datetime(2024, 12, 24).date(), # Christmas Eve
        datetime(2025, 7, 3).date(),
        datetime(2025, 11, 28).date(),
        datetime(2025, 12, 24).date(),
    }
    
    @classmethod
    def is_trading_day(cls, date: datetime) -> bool:
        """检查是否为交易日"""
        # 检查是否为周末
        if date.weekday() >= 5:  # Saturday = 5, Sunday = 6
            return False
        
        # 检查是否为节假日
        if date.date() in cls.US_HOLIDAYS:
            return False
        
        return True
    
    @classmethod
    def is_half_day(cls, date: datetime) -> bool:
        """检查是否为半日交易"""
        return date.date() in cls.HALF_DAYS
    
    @classmethod
    def get_market_hours(cls, date: datetime) -> tuple[str, str]:
        """获取市场交易时间"""
        if cls.is_half_day(date):
            return "09:30", "13:00"
        else:
            return "09:30", "16:00"


class ClockService:
    """
    权威时钟服务
    
    负责生成全局统一的时间信号，协调系统各组件的时序动作。
    主要功能：
    1. 分钟级 minute_close 事件
    2. 水印机制保证数据完整性
    3. 优雅期处理网络延迟
    4. 市场状态跟踪
    5. 健康检查和监控
    """
    
    def __init__(self, config: TradingConfig, port: int = 8001):
        self.config = config
        self.port = port
        self.producer: Optional[AsyncProducer] = None
        self.running = False
        self._clock_task: Optional[asyncio.Task] = None
        self._web_app: Optional[web.Application] = None
        self._web_runner: Optional[web.AppRunner] = None
        
        # 市场时区
        self.market_tz = ZoneInfo(config.market.timezone)
        
        # 时钟配置
        self.grace_period_seconds = 15  # 优雅期，等待数据到达
        self.watermark_delay_seconds = 45  # 水印延迟
        
        # 市场状态
        self.market_status = "unknown"
        self.last_minute_sent: Optional[datetime] = None
        self.market_open_time: Optional[datetime] = None
        self.market_close_time: Optional[datetime] = None
        
        # 指标
        self.metrics = ClockMetrics()
        self.start_time = datetime.now(timezone.utc)
        
        # 订阅者管理
        self.subscribers: Set[str] = set()
        
        # 错误重试
        self.max_retries = 3
        self.retry_delay_seconds = 5

        # Observability hooks
        self.observability = get_observability()
        
        logger.info("Clock service initialized",
                   timezone=config.market.timezone,
                   grace_period=self.grace_period_seconds,
                   watermark_delay=self.watermark_delay_seconds,
                   port=port)
    
    async def start(self):
        """启动时钟服务"""
        try:
            # 初始化 Kafka 生产者
            self.producer = AsyncProducer(self.config)
            await self.producer.start()
            
            # 启动 Web 服务器（健康检查和监控）
            await self._start_web_server()
            
            # 启动时钟循环
            self.running = True
            self._clock_task = asyncio.create_task(self._clock_loop())
            
            # 发送启动事件
            await self._send_admin_event("service_started", {
                "service": "clock_service",
                "version": "1.0.0",
                "config": {
                    "grace_period_seconds": self.grace_period_seconds,
                    "watermark_delay_seconds": self.watermark_delay_seconds
                }
            })
            
            logger.info("Clock service started successfully")
            
        except Exception as e:
            logger.error(f"Failed to start clock service: {e}")
            raise
    
    async def stop(self):
        """停止时钟服务"""
        logger.info("Stopping clock service...")
        
        # 发送停止事件
        if self.producer:
            await self._send_admin_event("service_stopping", {
                "service": "clock_service",
                "uptime_seconds": self.metrics.uptime_seconds,
                "total_events_sent": self.metrics.total_events_sent
            })
        
        # 停止时钟循环
        self.running = False
        if self._clock_task:
            self._clock_task.cancel()
            try:
                await self._clock_task
            except asyncio.CancelledError:
                pass
        
        # 停止 Web 服务器
        await self._stop_web_server()
        
        # 停止 Kafka 生产者
        if self.producer:
            await self.producer.stop()
        
        logger.info("Clock service stopped")
    
    async def _clock_loop(self):
        """主时钟循环"""
        consecutive_errors = 0
        
        while self.running:
            try:
                now = datetime.now(self.market_tz)
                
                # 更新运行时间
                self.metrics.uptime_seconds = (
                    datetime.now(timezone.utc) - self.start_time
                ).total_seconds()
                
                # 检查市场状态
                prev_status = self.market_status
                self.market_status = self._get_market_status(now)
                self.metrics.market_status = self.market_status
                
                # 状态变化时发送通知
                if prev_status != self.market_status:
                    await self._handle_market_status_change(prev_status, self.market_status)
                
                if self.market_status == "open":
                    # 市场开放，发送分钟时钟
                    await self._handle_market_open(now)
                    
                elif self.market_status == "pre_market":
                    # 盘前准备
                    await self._handle_pre_market(now)
                    await asyncio.sleep(60)
                    
                elif self.market_status == "after_market":
                    # 盘后处理
                    await self._handle_after_market(now)
                    await asyncio.sleep(60)
                    
                else:
                    # 测试模式：即使市场关闭也发送时钟事件
                    logger.info("测试模式：发送时钟事件", market_status=self.market_status)
                    await self._handle_market_open(now)
                
                # 重置错误计数
                consecutive_errors = 0
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                consecutive_errors += 1
                self.metrics.error_count += 1
                logger.error(f"Clock loop error (#{consecutive_errors}): {e}")
                
                if consecutive_errors >= self.max_retries:
                    logger.critical("Too many consecutive errors, clock service may be unhealthy")
                    await self._send_admin_event("service_unhealthy", {
                        "error_count": consecutive_errors,
                        "last_error": str(e)
                    })
                
                await asyncio.sleep(self.retry_delay_seconds)
    
    async def _handle_market_open(self, now: datetime):
        """处理市场开放时段"""
        # 计算下一个分钟边界
        next_minute = self._get_next_minute(now)
        wait_seconds = (next_minute - now).total_seconds()
        
        # 检查是否错过了分钟
        if self.last_minute_sent:
            missed = int((next_minute - self.last_minute_sent).total_seconds() / 60) - 1
            if missed > 0:
                self.metrics.missed_minutes += missed
                logger.warning(f"Missed {missed} minute(s)")
        
        # 等待到分钟边界 + 优雅期
        await asyncio.sleep(wait_seconds + self.grace_period_seconds)
        
        # 发送时钟事件
        await self._send_clock_event(next_minute)
    
    def _get_market_status(self, now: datetime) -> str:
        """获取市场状态"""
        # 检查是否为交易日
        if not TradingCalendar.is_trading_day(now):
            return "closed"
        
        # 获取市场时间
        market_open_str, market_close_str = TradingCalendar.get_market_hours(now)
        self.market_open_time = self._parse_market_time(now, market_open_str)
        self.market_close_time = self._parse_market_time(now, market_close_str)
        
        # 判断市场状态
        if now < self.market_open_time - timedelta(minutes=30):
            return "closed"
        elif now < self.market_open_time:
            return "pre_market"
        elif now < self.market_close_time:
            return "open"
        elif now < self.market_close_time + timedelta(minutes=30):
            return "after_market"
        else:
            return "closed"
    
    def _parse_market_time(self, date: datetime, time_str: str) -> datetime:
        """解析市场时间"""
        hour, minute = map(int, time_str.split(':'))
        return date.replace(hour=hour, minute=minute, second=0, microsecond=0)
    
    def _get_next_minute(self, now: datetime) -> datetime:
        """获取下一个分钟边界"""
        next_minute = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        return next_minute
    
    async def _send_clock_event(self, minute: datetime):
        """发送时钟事件"""
        # 计算水印时间
        watermark = minute - timedelta(seconds=self.watermark_delay_seconds)
        self.metrics.current_watermark = watermark

        operation_started = datetime.now(timezone.utc)
        
        # 构建时钟事件
        clock_event = {
            "minute": minute.isoformat(),
            "watermark": watermark.isoformat(),
            "event_type": "minute_close",  # 添加事件类型
            "market_status": self.market_status,
            "grace_period_seconds": self.grace_period_seconds,
            "sequence_number": self._get_sequence_number(minute),
            "is_half_day": TradingCalendar.is_half_day(minute),
            "market_open": self.market_open_time.isoformat() if self.market_open_time else None,
            "market_close": self.market_close_time.isoformat() if self.market_close_time else None,
            "subscribers": len(self.subscribers)
        }
        
        # 发送到 Kafka
        try:
            # 格式化topic名称
            clock_topic = self.config.kafka_topics.clock.format(env=self.config.env.env)
            await self.producer.send_message(
                topic=clock_topic,
                payload=clock_event,
                key=f"clock_{minute.strftime('%Y%m%d_%H%M')}",
                source="clock_service"
            )

            self.last_minute_sent = minute
            self.metrics.last_event_time = minute
            self.metrics.total_events_sent += 1

            if self.observability:
                duration = (
                    datetime.now(timezone.utc) - operation_started
                ).total_seconds()
                self.observability.record_operation_latency(
                    "clock_event_dispatch", duration
                )

            logger.info("Clock event sent",
                       minute=minute.isoformat(),
                       watermark=watermark.isoformat(),
                       sequence=clock_event["sequence_number"])
            
        except Exception as e:
            logger.error(f"Failed to send clock event: {e}")
            self.metrics.error_count += 1
            raise
    
    def _get_sequence_number(self, minute: datetime) -> int:
        """生成序列号"""
        # 基于当天的分钟数生成序列号
        start_of_day = minute.replace(hour=0, minute=0, second=0, microsecond=0)
        minutes_since_start = int((minute - start_of_day).total_seconds() / 60)
        return minutes_since_start
    
    async def _handle_market_status_change(self, old_status: str, new_status: str):
        """处理市场状态变化"""
        logger.info(f"Market status changed: {old_status} -> {new_status}")
        
        event = {
            "event_type": "market_status_change",
            "old_status": old_status,
            "new_status": new_status,
            "timestamp": datetime.now(self.market_tz).isoformat()
        }
        
        await self._send_admin_event("market_status_change", event)
    
    async def _handle_pre_market(self, now: datetime):
        """处理盘前事件"""
        # 只在第一次进入盘前状态时发送
        if not hasattr(self, '_pre_market_sent'):
            self._pre_market_sent = False
        
        if not self._pre_market_sent:
            event = {
                "event_type": "pre_market",
                "timestamp": now.isoformat(),
                "market_open_time": self.market_open_time.isoformat() if self.market_open_time else None,
                "is_half_day": TradingCalendar.is_half_day(now)
            }
            
            await self._send_admin_event("pre_market", event)
            self._pre_market_sent = True
            
            logger.info("Pre-market event sent")
    
    async def _handle_after_market(self, now: datetime):
        """处理盘后事件"""
        # 只在第一次进入盘后状态时发送
        if not hasattr(self, '_after_market_sent'):
            self._after_market_sent = False
        
        if not self._after_market_sent:
            event = {
                "event_type": "after_market",
                "timestamp": now.isoformat(),
                "market_close_time": self.market_close_time.isoformat() if self.market_close_time else None,
                "total_minutes_sent": self.metrics.total_events_sent,
                "missed_minutes": self.metrics.missed_minutes
            }
            
            await self._send_admin_event("after_market", event)
            self._after_market_sent = True
            
            # 重置标志以便下一个交易日
            self._pre_market_sent = False
            
            logger.info("After-market event sent")
    
    async def _send_admin_event(self, event_type: str, data: Dict[str, Any]):
        """发送管理事件"""
        if not self.producer:
            return
        
        try:
            await self.producer.send_message(
                topic=self.config.kafka_topics.admin,
                payload={
                    "event_type": event_type,
                    "service": "clock_service",
                    "data": data
                },
                source="clock_service"
            )
        except Exception as e:
            logger.error(f"Failed to send admin event: {e}")
    
    # ============ Web 服务器和健康检查 ============
    
    async def _start_web_server(self):
        """启动 Web 服务器"""
        self._web_app = web.Application()
        self._web_app.router.add_get('/health', self._health_check_handler)
        self._web_app.router.add_get('/metrics', self._metrics_handler)
        self._web_app.router.add_post('/subscribe', self._subscribe_handler)
        self._web_app.router.add_post('/unsubscribe', self._unsubscribe_handler)
        self._web_app.router.add_get('/status', self._status_handler)
        
        self._web_runner = web.AppRunner(self._web_app)
        await self._web_runner.setup()
        
        site = web.TCPSite(self._web_runner, '0.0.0.0', self.port)
        await site.start()
        
        logger.info(f"Web server started on port {self.port}")
    
    async def _stop_web_server(self):
        """停止 Web 服务器"""
        if self._web_runner:
            await self._web_runner.cleanup()
            logger.info("Web server stopped")
    
    async def _health_check_handler(self, request: web.Request) -> web.Response:
        """健康检查端点"""
        health_status = "healthy"
        issues = []
        
        # 检查 Kafka 连接
        if not self.producer:
            health_status = "unhealthy"
            issues.append("Kafka producer not initialized")
        
        # 检查时钟循环
        if not self.running or (self._clock_task and self._clock_task.done()):
            health_status = "unhealthy"
            issues.append("Clock loop not running")
        
        # 检查错误率
        if self.metrics.error_count > 10:
            health_status = "degraded"
            issues.append(f"High error count: {self.metrics.error_count}")
        
        # 检查是否长时间没有发送事件（市场开放时）
        if self.market_status == "open" and self.metrics.last_event_time:
            time_since_last = (datetime.now(timezone.utc) - self.metrics.last_event_time).total_seconds()
            if time_since_last > 120:  # 2分钟
                health_status = "degraded"
                issues.append(f"No events sent for {time_since_last:.0f} seconds")
        
        response_data = {
            "status": health_status,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "uptime_seconds": self.metrics.uptime_seconds,
            "issues": issues
        }
        
        status_code = 200 if health_status == "healthy" else 503
        return web.json_response(response_data, status=status_code)
    
    async def _metrics_handler(self, request: web.Request) -> web.Response:
        """指标端点"""
        metrics_dict = asdict(self.metrics)
        
        # 转换时间为字符串
        if self.metrics.last_event_time:
            metrics_dict["last_event_time"] = self.metrics.last_event_time.isoformat()
        if self.metrics.current_watermark:
            metrics_dict["current_watermark"] = self.metrics.current_watermark.isoformat()
        
        return web.json_response(metrics_dict)
    
    async def _subscribe_handler(self, request: web.Request) -> web.Response:
        """订阅端点"""
        try:
            data = await request.json()
            service_name = data.get("service_name")
            
            if service_name:
                self.subscribers.add(service_name)
                self.metrics.subscribers = len(self.subscribers)
                
                logger.info(f"Service subscribed: {service_name}")
                return web.json_response({"status": "subscribed", "service": service_name})
            else:
                return web.json_response(
                    {"error": "service_name required"}, 
                    status=400
                )
        except Exception as e:
            return web.json_response(
                {"error": str(e)}, 
                status=400
            )
    
    async def _unsubscribe_handler(self, request: web.Request) -> web.Response:
        """取消订阅端点"""
        try:
            data = await request.json()
            service_name = data.get("service_name")
            
            if service_name and service_name in self.subscribers:
                self.subscribers.remove(service_name)
                self.metrics.subscribers = len(self.subscribers)
                
                logger.info(f"Service unsubscribed: {service_name}")
                return web.json_response({"status": "unsubscribed", "service": service_name})
            else:
                return web.json_response(
                    {"error": "service not found"}, 
                    status=404
                )
        except Exception as e:
            return web.json_response(
                {"error": str(e)}, 
                status=400
            )
    
    async def _status_handler(self, request: web.Request) -> web.Response:
        """状态端点"""
        status = {
            "service": "clock_service",
            "version": "1.0.0",
            "running": self.running,
            "market_status": self.market_status,
            "market_timezone": str(self.market_tz),
            "current_time": datetime.now(self.market_tz).isoformat(),
            "market_open": self.market_open_time.isoformat() if self.market_open_time else None,
            "market_close": self.market_close_time.isoformat() if self.market_close_time else None,
            "is_trading_day": TradingCalendar.is_trading_day(datetime.now(self.market_tz)),
            "is_half_day": TradingCalendar.is_half_day(datetime.now(self.market_tz)),
            "config": {
                "grace_period_seconds": self.grace_period_seconds,
                "watermark_delay_seconds": self.watermark_delay_seconds
            },
            "metrics": {
                "total_events_sent": self.metrics.total_events_sent,
                "missed_minutes": self.metrics.missed_minutes,
                "error_count": self.metrics.error_count,
                "subscribers": len(self.subscribers)
            }
        }
        
        return web.json_response(status)


async def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Clock Service - System Heartbeat")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)"
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8001,
        help="HTTP port for health check and metrics (default: 8001)",
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=9101,
        help="Prometheus metrics exporter port (default: 9101)",
    )
    parser.add_argument(
        "--otel-endpoint",
        type=str,
        default=None,
        help="OTLP collector endpoint, e.g. http://localhost:4317",
    )
    parser.add_argument(
        "--log-dir",
        type=str,
        default=None,
        help="Optional directory to persist structured logs",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging"
    )

    args = parser.parse_args()

    log_level = "DEBUG" if args.verbose else "INFO"

    logging_settings = LoggingSettings(
        level=log_level,
        json_output=True,
        log_dir=Path(args.log_dir) if args.log_dir else None,
    )

    prometheus_settings = PrometheusSettings(port=args.metrics_port)
    tracing_settings = TracingSettings(
        enabled=True,
        service_version="1.0.0",
        exporter_endpoint=args.otel_endpoint,
    )
    slo_thresholds = SLOThresholds(
        max_end_to_end_latency_seconds=90,
        max_consumer_lag=5,
        min_throughput_per_minute=1,
    )

    setup_observability(
        service_name="clock_service",
        environment=args.env,
        prometheus=prometheus_settings,
        tracing=tracing_settings,
        logging_settings=logging_settings,
        slo_thresholds=slo_thresholds,
        extra_labels={"component": "clock"},
    )

    # 加载配置
    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "clock_service"
    config.service.metrics_port = args.metrics_port

    # 创建服务
    service = ClockService(config, port=args.port)
    
    # 信号处理
    shutdown_event = asyncio.Event()
    
    def signal_handler(sig, frame):
        logger.info(f"Received signal {sig}, shutting down...")
        shutdown_event.set()
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        # 启动服务
        await service.start()
        
        logger.info("=" * 50)
        logger.info("Clock Service Running")
        logger.info(f"Environment: {args.env}")
        logger.info(f"HTTP Port: {args.port}")
        logger.info(f"Health Check: http://localhost:{args.port}/health")
        logger.info(f"Metrics: http://localhost:{args.port}/metrics")
        logger.info(
            "Prometheus exporter",
            endpoint=f"http://localhost:{args.metrics_port}/metrics",
        )
        logger.info(f"Status: http://localhost:{args.port}/status")
        logger.info("Press Ctrl+C to stop")
        logger.info("=" * 50)

        # 等待停止信号
        await shutdown_event.wait()
        
    except Exception as e:
        logger.error(f"Service failed: {e}")
        sys.exit(1)
    finally:
        await service.stop()
        logger.info("Clock service shutdown complete")
        shutdown_observability()


if __name__ == "__main__":
    asyncio.run(main())
