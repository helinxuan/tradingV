"""权威时钟服务 - 系统时序协调器"""
import asyncio
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any
import pytz
import structlog
from zoneinfo import ZoneInfo

from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, ServiceConfig

logger = structlog.get_logger()


class ClockService:
    """
    权威时钟服务
    
    负责生成全局统一的时间信号，协调系统各组件的时序动作。
    主要功能：
    1. 分钟级 minute_close 事件
    2. 水印机制保证数据完整性
    3. 优雅期处理网络延迟
    4. 市场状态跟踪
    """
    
    def __init__(self, config: TradingConfig):
        self.config = config
        self.producer = AsyncProducer(config)
        self.running = False
        self._task: Optional[asyncio.Task] = None
        
        # 市场时区
        self.market_tz = ZoneInfo(config.market.timezone)
        
        # 时钟配置
        self.grace_period_seconds = 15  # 优雅期，等待数据到达
        self.watermark_delay_seconds = 45  # 水印延迟
        
        # 市场状态
        self.market_status = "closed"
        self.last_minute_sent: Optional[datetime] = None
        
        logger.info("Clock service initialized",
                   timezone=config.market.timezone,
                   grace_period=self.grace_period_seconds,
                   watermark_delay=self.watermark_delay_seconds)
    
    async def start(self):
        """启动时钟服务"""
        await self.producer.start()
        self.running = True
        self._task = asyncio.create_task(self._clock_loop())
        logger.info("Clock service started")
    
    async def stop(self):
        """停止时钟服务"""
        self.running = False
        if self._task:
            await self._task
        await self.producer.stop()
        logger.info("Clock service stopped")
    
    async def _clock_loop(self):
        """主时钟循环"""
        while self.running:
            try:
                now = datetime.now(self.market_tz)
                
                # 检查市场状态
                self.market_status = self._get_market_status(now)
                
                if self.market_status == "open":
                    # 计算下一个分钟边界
                    next_minute = self._get_next_minute(now)
                    wait_seconds = (next_minute - now).total_seconds()
                    
                    # 等待到分钟边界 + 优雅期
                    await asyncio.sleep(wait_seconds + self.grace_period_seconds)
                    
                    # 发送时钟事件
                    await self._send_clock_event(next_minute)
                    
                elif self.market_status == "pre_market":
                    # 盘前准备
                    await self._handle_pre_market()
                    await asyncio.sleep(60)
                    
                elif self.market_status == "after_market":
                    # 盘后处理
                    await self._handle_after_market()
                    await asyncio.sleep(60)
                    
                else:
                    # 休市状态，降低检查频率
                    await asyncio.sleep(300)  # 5分钟检查一次
                    
            except Exception as e:
                logger.error("Clock loop error", error=str(e))
                await asyncio.sleep(5)
    
    def _get_market_status(self, now: datetime) -> str:
        """获取市场状态"""
        # 检查是否为交易日
        if not self._is_trading_day(now):
            return "closed"
        
        # 解析市场时间
        market_open = self._parse_market_time(now, self.config.market.market_open)
        market_close = self._parse_market_time(now, self.config.market.market_close)
        
        # 判断市场状态
        if now < market_open - timedelta(minutes=30):
            return "closed"
        elif now < market_open:
            return "pre_market"
        elif now < market_close:
            return "open"
        elif now < market_close + timedelta(minutes=30):
            return "after_market"
        else:
            return "closed"
    
    def _is_trading_day(self, date: datetime) -> bool:
        """检查是否为交易日"""
        # 简化版本：排除周末
        # TODO: 集成完整的交易日历 API
        return date.weekday() < 5  # Monday = 0, Friday = 4
    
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
        
        # 构建时钟事件
        clock_event = {
            "minute": minute.isoformat(),
            "watermark": watermark.isoformat(),
            "market_status": self.market_status,
            "grace_period_seconds": self.grace_period_seconds,
            "sequence_number": self._get_sequence_number(minute)
        }
        
        # 发送到 Kafka
        await self.producer.send_message(
            topic=self.config.kafka_topics.clock,
            payload=clock_event,
            key=f"clock_{minute.strftime('%Y%m%d_%H%M')}",
            source="clock_service"
        )
        
        self.last_minute_sent = minute
        
        logger.info("Clock event sent",
                   minute=minute.isoformat(),
                   watermark=watermark.isoformat(),
                   market_status=self.market_status)
    
    def _get_sequence_number(self, minute: datetime) -> int:
        """生成序列号"""
        # 基于当天的分钟数生成序列号
        start_of_day = minute.replace(hour=0, minute=0, second=0, microsecond=0)
        minutes_since_start = int((minute - start_of_day).total_seconds() / 60)
        return minutes_since_start
    
    async def _handle_pre_market(self):
        """处理盘前事件"""
        event = {
            "event_type": "pre_market",
            "timestamp": datetime.now(self.market_tz).isoformat(),
            "market_open_time": self._parse_market_time(
                datetime.now(self.market_tz),
                self.config.market.market_open
            ).isoformat()
        }
        
        await self.producer.send_message(
            topic=self.config.kafka_topics.admin,
            payload=event,
            source="clock_service"
        )
        
        logger.info("Pre-market event sent")
    
    async def _handle_after_market(self):
        """处理盘后事件"""
        event = {
            "event_type": "after_market",
            "timestamp": datetime.now(self.market_tz).isoformat(),
            "market_close_time": self._parse_market_time(
                datetime.now(self.market_tz),
                self.config.market.market_close
            ).isoformat(),
            "total_minutes_sent": self._calculate_total_minutes()
        }
        
        await self.producer.send_message(
            topic=self.config.kafka_topics.admin,
            payload=event,
            source="clock_service"
        )
        
        logger.info("After-market event sent")
    
    def _calculate_total_minutes(self) -> int:
        """计算当天发送的分钟数"""
        # TODO: 实现统计逻辑
        return 390  # 标准交易日 6.5 小时


async def main():
    """主函数"""
    # 加载配置
    config = TradingConfig.load()
    config.service.name = "clock_service"
    
    # 创建并启动服务
    service = ClockService(config)
    
    try:
        await service.start()
        # 保持服务运行
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down clock service...")
        await service.stop()


if __name__ == "__main__":
    # 配置日志
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer()
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    asyncio.run(main())