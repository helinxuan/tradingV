#!/usr/bin/env python3
"""
简单Kafka监控 - 查看实际消息内容
"""
import asyncio
import json
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent))

from aiokafka import AIOKafkaConsumer
import structlog

logger = structlog.get_logger()

async def monitor_kafka():
    """监控Kafka消息"""
    consumer = None
    try:
        consumer = AIOKafkaConsumer(
            'market.dev.v1',
            bootstrap_servers='192.168.0.3:9092',
            group_id='simple_monitor',
            auto_offset_reset='latest',
        )
        
        await consumer.start()
        logger.info("🚀 开始监控market.dev.v1...")
        
        count = 0
        async for message in consumer:
            count += 1
            
            try:
                # 解析消息
                data = json.loads(message.value.decode('utf-8'))
                
                # 提取关键信息
                payload = data.get('payload', {})
                bars = payload.get('bars', [])
                minute = payload.get('market_minute', 'unknown')
                
                logger.info(f"📈 消息 #{count}", 
                           minute=minute,
                           symbols=len(bars))
                
                # 显示第一只股票的数据
                if bars:
                    first_bar = bars[0]
                    logger.info(f"   样本: {first_bar['symbol']} ${first_bar['close']:.2f}")
                
                # 只显示前10条消息
                if count >= 10:
                    break
                    
            except Exception as e:
                logger.error("解析消息失败", error=str(e))
                logger.info("原始消息", data=message.value[:200])
                
    except Exception as e:
        logger.error("监控失败", error=str(e))
    finally:
        if consumer:
            await consumer.stop()

if __name__ == "__main__":
    asyncio.run(monitor_kafka())
