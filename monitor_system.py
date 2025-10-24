#!/usr/bin/env python3
"""
系统监控脚本 - 监控风控与执行系统的完整运行状态
独立于启动脚本运行，提供实时监控和统计
"""

import asyncio
import json
import time
from datetime import datetime, timedelta
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Dict, List, Optional
import aiohttp
import structlog
from aiokafka import AIOKafkaConsumer

logger = structlog.get_logger()

@dataclass
class SystemStats:
    """系统统计信息"""
    signals_received: int = 0
    orders_generated: int = 0
    fills_processed: int = 0
    risk_blocks: int = 0
    start_time: datetime = None
    last_signal_time: Optional[datetime] = None
    last_order_time: Optional[datetime] = None
    last_fill_time: Optional[datetime] = None

class SystemMonitor:
    """系统监控器"""
    
    def __init__(self, env: str = "dev"):
        self.env = env
        self.stats = SystemStats(start_time=datetime.now())
        self.signal_buffer = deque(maxlen=100)  # 保存最近100个信号
        self.order_buffer = deque(maxlen=100)   # 保存最近100个订单
        self.fill_buffer = deque(maxlen=100)    # 保存最近100个成交
        
        # 服务健康状态
        self.service_health = {}
        self.services = {
            "clock": "http://localhost:8001/health",
            "qlib_online": "http://localhost:8003/health",
            "decision_engine": "http://localhost:8004/health",
            "tiger_adapter": "http://localhost:8005/health",
            "realtime_aggregator": "http://localhost:8008/health",
        }
        
        # Kafka topics
        self.topics = {
            "signals": f"signals.{env}.v1.momentum",
            "orders": f"orders.unified.{env}.v1.core",
            "fills": f"fills.{env}.v1.core"
        }
        
        # 消费者
        self.consumers = {}
        
    async def start(self):
        """启动监控"""
        print("🚀 启动风控与执行系统监控")
        print("=" * 80)
        print(f"⏰ 启动时间: {self.stats.start_time.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"🌍 环境: {self.env}")
        print(f"📡 监控Topics: {list(self.topics.values())}")
        print("=" * 80)
        
        # 启动所有监控任务
        tasks = [
            asyncio.create_task(self._monitor_signals()),
            asyncio.create_task(self._monitor_orders()),
            asyncio.create_task(self._monitor_fills()),
            asyncio.create_task(self._monitor_services()),
            asyncio.create_task(self._display_stats())
        ]
        
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            print("\n⏹️ 监控停止")
        finally:
            await self._cleanup()
    
    async def _monitor_signals(self):
        """监控信号"""
        consumer = AIOKafkaConsumer(
            self.topics["signals"],
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'system_monitor_signals_{int(time.time())}',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['signals'] = consumer
        
        try:
            await consumer.start()
            async for message in consumer:
                self.stats.signals_received += 1
                self.stats.last_signal_time = datetime.now()
                
                signal_data = message.value
                payload = signal_data.get('payload', signal_data)
                
                self.signal_buffer.append({
                    'time': datetime.now(),
                    'symbol': payload.get('symbol'),
                    'signal_type': payload.get('signal_type'),
                    'strength': payload.get('signal_strength'),
                    'strategy': payload.get('strategy')
                })
                
        except Exception as e:
            logger.error("Signal monitoring error", error=str(e))
    
    async def _monitor_orders(self):
        """监控订单"""
        consumer = AIOKafkaConsumer(
            self.topics["orders"],
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'system_monitor_orders_{int(time.time())}',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['orders'] = consumer
        
        try:
            await consumer.start()
            async for message in consumer:
                order_data = message.value
                payload = order_data.get('payload', order_data)
                
                # 区分新订单和状态更新
                if payload.get('status') in ['pending', None]:
                    self.stats.orders_generated += 1
                    self.stats.last_order_time = datetime.now()
                    
                    self.order_buffer.append({
                        'time': datetime.now(),
                        'symbol': payload.get('symbol'),
                        'side': payload.get('side'),
                        'quantity': payload.get('quantity'),
                        'client_oid': payload.get('client_oid'),
                        'strategy': payload.get('strategy')
                    })
                
                # 检查是否有风控拦截
                if payload.get('status') == 'rejected':
                    self.stats.risk_blocks += 1
                
        except Exception as e:
            logger.error("Order monitoring error", error=str(e))
    
    async def _monitor_fills(self):
        """监控成交"""
        consumer = AIOKafkaConsumer(
            self.topics["fills"],
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'system_monitor_fills_{int(time.time())}',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['fills'] = consumer
        
        try:
            await consumer.start()
            async for message in consumer:
                self.stats.fills_processed += 1
                self.stats.last_fill_time = datetime.now()
                
                fill_data = message.value
                payload = fill_data.get('payload', fill_data)
                
                self.fill_buffer.append({
                    'time': datetime.now(),
                    'symbol': payload.get('symbol'),
                    'side': payload.get('side'),
                    'quantity': payload.get('fill_quantity'),
                    'price': payload.get('fill_price'),
                    'client_oid': payload.get('client_oid')
                })
                
        except Exception as e:
            logger.error("Fill monitoring error", error=str(e))
    
    async def _monitor_services(self):
        """监控服务健康状态"""
        # 等待5秒让服务完全启动
        await asyncio.sleep(5)
        
        async with aiohttp.ClientSession() as session:
            while True:
                for service_name, health_url in self.services.items():
                    try:
                        async with session.get(health_url, timeout=5) as resp:
                            if resp.status == 200:
                                self.service_health[service_name] = {
                                    'status': 'healthy',
                                    'last_check': datetime.now()
                                }
                            else:
                                self.service_health[service_name] = {
                                    'status': 'unhealthy',
                                    'last_check': datetime.now(),
                                    'error': f'HTTP {resp.status}'
                                }
                                logger.warning(f"Service health check failed", 
                                             service=service_name, 
                                             status=resp.status,
                                             url=health_url)
                    except Exception as e:
                        self.service_health[service_name] = {
                            'status': 'error',
                            'last_check': datetime.now(),
                            'error': str(e)
                        }
                        logger.warning(f"Service health check error", 
                                     service=service_name, 
                                     error=str(e),
                                     url=health_url)
                
                await asyncio.sleep(10)  # 每10秒检查一次
    
    async def _display_stats(self):
        """显示实时统计"""
        while True:
            await asyncio.sleep(5)  # 每5秒更新一次
            self._print_dashboard()
    
    def _print_dashboard(self):
        """打印监控面板"""
        # 清屏并移动到顶部
        print("\033[2J\033[H", end="")
        
        now = datetime.now()
        runtime = now - self.stats.start_time
        
        print("🎯 风控与执行系统实时监控面板")
        print("=" * 80)
        print(f"⏰ 当前时间: {now.strftime('%Y-%m-%d %H:%M:%S')} | 运行时间: {str(runtime).split('.')[0]}")
        print(f"🌍 环境: {self.env}")
        
        # 服务状态
        print("\n🏥 服务健康状态:")
        print("-" * 40)
        for service_name, health_info in self.service_health.items():
            status = health_info.get('status', 'unknown')
            if status == 'healthy':
                status_icon = "✅"
            elif status == 'unhealthy':
                status_icon = "⚠️"
            else:
                status_icon = "❌"
            
            last_check = health_info.get('last_check')
            check_time = last_check.strftime('%H:%M:%S') if last_check else 'Never'
            print(f"{status_icon} {service_name:15} | {status:10} | 检查时间: {check_time}")
        
        # 数据流统计
        print("\n📊 数据流统计:")
        print("-" * 40)
        print(f"📡 接收信号: {self.stats.signals_received:6d} | 最近: {self._format_time(self.stats.last_signal_time)}")
        print(f"📝 生成订单: {self.stats.orders_generated:6d} | 最近: {self._format_time(self.stats.last_order_time)}")
        print(f"💰 处理成交: {self.stats.fills_processed:6d} | 最近: {self._format_time(self.stats.last_fill_time)}")
        print(f"🛡️ 风控拦截: {self.stats.risk_blocks:6d}")
        
        # 转换效率
        signal_to_order_rate = (self.stats.orders_generated / max(self.stats.signals_received, 1)) * 100
        order_to_fill_rate = (self.stats.fills_processed / max(self.stats.orders_generated, 1)) * 100
        print(f"🎯 信号→订单转换率: {signal_to_order_rate:.1f}%")
        print(f"💹 订单→成交转换率: {order_to_fill_rate:.1f}%")
        
        # 最近活动
        print("\n🔄 最近活动 (最近5条):")
        print("-" * 40)
        
        # 显示最近的信号
        if self.signal_buffer:
            print("📡 最近信号:")
            for signal in list(self.signal_buffer)[-3:]:
                time_str = signal['time'].strftime('%H:%M:%S')
                print(f"   {time_str} | {signal['symbol']} | {signal['signal_type']} | {signal['strategy']}")
        
        # 显示最近的订单
        if self.order_buffer:
            print("📝 最近订单:")
            for order in list(self.order_buffer)[-3:]:
                time_str = order['time'].strftime('%H:%M:%S')
                print(f"   {time_str} | {order['symbol']} | {order['side']} {order['quantity']}")
        
        # 显示最近的成交
        if self.fill_buffer:
            print("💰 最近成交:")
            for fill in list(self.fill_buffer)[-3:]:
                time_str = fill['time'].strftime('%H:%M:%S')
                price = fill['price'] or 'N/A'
                print(f"   {time_str} | {fill['symbol']} | {fill['side']} {fill['quantity']} @ {price}")
        
        print("\n" + "=" * 80)
        print("💡 提示: 按 Ctrl+C 停止监控")
    
    def _format_time(self, dt: Optional[datetime]) -> str:
        """格式化时间显示"""
        if dt is None:
            return "从未"
        
        now = datetime.now()
        diff = (now - dt).total_seconds()
        
        if diff < 60:
            return f"{int(diff)}秒前"
        elif diff < 3600:
            return f"{int(diff/60)}分钟前"
        else:
            return dt.strftime('%H:%M:%S')
    
    async def _cleanup(self):
        """清理资源"""
        for consumer in self.consumers.values():
            try:
                await consumer.stop()
            except:
                pass

async def main():
    """主函数"""
    import argparse
    
    parser = argparse.ArgumentParser(description="风控与执行系统监控")
    parser.add_argument("--env", choices=["dev", "paper", "live"], default="dev",
                       help="环境 (default: dev)")
    
    args = parser.parse_args()
    
    # 配置日志
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer()
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    monitor = SystemMonitor(env=args.env)
    await monitor.start()

if __name__ == "__main__":
    asyncio.run(main())
