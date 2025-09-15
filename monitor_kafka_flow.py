#!/usr/bin/env python3
"""
监控Kafka数据流 - 观察Mock Data Generator发送的数据
"""
import asyncio
import json
import sys
from pathlib import Path
from datetime import datetime
import signal

# 添加项目路径
sys.path.append(str(Path(__file__).parent))

from aiokafka import AIOKafkaConsumer
import structlog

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

logger = structlog.get_logger()


class KafkaMonitor:
    """Kafka数据流监控器"""
    
    def __init__(self):
        self.consumer = None
        self.running = True
        self.message_count = 0
        self.clock_count = 0
        self.market_count = 0
        
    async def start_monitoring(self):
        """开始监控"""
        try:
            # 创建消费者
            self.consumer = AIOKafkaConsumer(
                'clock.dev.v1',
                'market.dev.v1',
                bootstrap_servers='192.168.0.3:9092',
                group_id='monitor_group',
                auto_offset_reset='latest',  # 只接收新消息
                value_deserializer=lambda m: json.loads(m.decode('utf-8'))
            )
            
            await self.consumer.start()
            logger.info("🚀 开始监控Kafka数据流...")
            logger.info("📺 监控topics: clock.dev.v1, market.dev.v1")
            logger.info("⌨️  按 Ctrl+C 停止监控")
            
            async for message in self.consumer:
                if not self.running:
                    break
                    
                await self.process_message(message)
                
        except Exception as e:
            logger.error("监控失败", error=str(e))
        finally:
            if self.consumer:
                await self.consumer.stop()
    
    async def process_message(self, message):
        """处理消息"""
        try:
            self.message_count += 1
            topic = message.topic
            timestamp = datetime.fromtimestamp(message.timestamp / 1000).strftime('%H:%M:%S')
            
            if topic == 'clock.dev.v1':
                self.clock_count += 1
                payload = message.value.get('payload', {})
                event_type = payload.get('event_type', 'unknown')
                
                logger.info(f"🕐 CLOCK [{timestamp}]", 
                           event=event_type,
                           total_clock=self.clock_count)
                
            elif topic == 'market.dev.v1':
                self.market_count += 1
                payload = message.value.get('payload', {})
                bars = payload.get('bars', [])
                minute = payload.get('market_minute', 'unknown')
                
                logger.info(f"📈 MARKET [{timestamp}]", 
                           minute=f"{minute//60:02d}:{minute%60:02d}",
                           symbols=len(bars),
                           total_market=self.market_count)
                
                # 显示前3只股票的数据样本
                for i, bar in enumerate(bars[:3]):
                    logger.info(f"   {bar['symbol']}: ${bar['close']:.2f} 量:{bar['volume']:,}")
            
            # 每10条消息显示一次统计
            if self.message_count % 10 == 0:
                logger.info("📊 统计", 
                           total=self.message_count,
                           clock=self.clock_count, 
                           market=self.market_count)
                
        except Exception as e:
            logger.error("处理消息失败", error=str(e), topic=message.topic)
    
    def stop(self):
        """停止监控"""
        self.running = False


# 全局监控器实例
monitor = KafkaMonitor()

def signal_handler(signum, frame):
    """信号处理器"""
    logger.info("💤 收到停止信号，正在退出...")
    monitor.stop()

async def main():
    """主函数"""
    # 注册信号处理器
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    try:
        await monitor.start_monitoring()
    except KeyboardInterrupt:
        logger.info("💤 监控被用户中断")
    finally:
        logger.info("📊 最终统计", 
                   total=monitor.message_count,
                   clock=monitor.clock_count, 
                   market=monitor.market_count)

if __name__ == "__main__":
    asyncio.run(main())
