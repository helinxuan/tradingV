#!/usr/bin/env python3
"""
Mock Data Generator - 模拟数据生成器
替代Tiger API，使用qlib数据生成实时分钟线数据流

按照架构设计图：
数据采集层 → Kafka事件总线 → ClickHouse存储
"""
import argparse
import os
import sys
import asyncio
import random
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
import pandas as pd
import numpy as np
import qlib
from qlib.config import REG_US

# 添加项目根目录到路径
sys.path.append(str(Path(__file__).parent.parent.parent.parent))

from configs.base import EnvConfig
from infrastructure.kafka.producer import AsyncProducer
from services.common import ServiceHealthServer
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


class MockDataGenerator:
    """
    模拟数据生成器
    
    功能：
    1. 从qlib_data_us_1d_latest读取历史数据
    2. 生成实时分钟线数据
    3. 发送到Kafka market.dev.v1 topic
    4. 与Clock Service同步
    """
    
    def __init__(self, env: str = "dev", port: int = 8002):
        print("开始初始化MockDataGenerator...")
        self.env = env
        self.port = port
        print("创建EnvConfig...")
        self.config = EnvConfig()
        print("EnvConfig创建完成")
        
        # 初始化qlib
        print("设置qlib数据路径...")
        self.qlib_data_path = Path("data/qlib_data_us_1d_latest").absolute()
        if not self.qlib_data_path.exists():
            raise FileNotFoundError(f"Qlib数据路径不存在: {self.qlib_data_path}")
        print(f"qlib数据路径: {self.qlib_data_path}")
        
        print("初始化qlib...")
        qlib.init(provider_uri=str(self.qlib_data_path), region=REG_US)
        print("qlib初始化完成")
        
        # 股票池 - 选择流动性好的大盘股
        self.symbols = [
            "AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", 
            "NFLX", "AMD", "CRM", "ADBE", "PYPL", "INTC", "CSCO"
        ]
        print(f"股票池设置完成: {len(self.symbols)} 只股票")
        
        # Kafka生产者
        self.kafka_producer = None
        self.market_topic = f"market.{env}.v1"
        print(f"市场topic: {self.market_topic}")
        
        # 创建配置对象
        print("加载TradingConfig...")
        from configs.base import TradingConfig
        self.trading_config = TradingConfig.load()
        print("TradingConfig加载完成")
        
        # 数据缓存
        self.daily_data = {}
        self.current_date = None
        self.current_minute = 0
        
        # 交易时间 (美股时间)
        self.market_open = 9 * 60 + 30  # 9:30 AM
        self.market_close = 16 * 60     # 4:00 PM

        print("MockDataGenerator初始化完成")
        logger.info("MockDataGenerator初始化完成",
                   symbols=len(self.symbols),
                   data_path=self.qlib_data_path)

        self.running = False
        self.last_publish_time: Optional[datetime] = None
        self.last_error: Optional[str] = None
        self.health_server = ServiceHealthServer(self.port, self._health_status)
    
    async def initialize(self):
        """初始化组件"""
        try:
            self.last_error = None
            logger.info("开始初始化Kafka生产者...")
            # 初始化Kafka生产者
            self.kafka_producer = AsyncProducer(self.trading_config)
            await self.kafka_producer.start()
            logger.info("Kafka生产者初始化成功")
            
            # 加载历史数据
            logger.info("开始加载历史数据...")
            await self.load_historical_data()
            logger.info("历史数据加载完成")

            logger.info("MockDataGenerator初始化成功")

        except Exception as e:
            self.last_error = str(e)
            logger.error("MockDataGenerator初始化失败", error=str(e))
            raise
    
    async def load_historical_data(self):
        """加载历史数据"""
        try:
            logger.info("正在加载历史数据...")
            
            # 读取instruments文件获取可用股票
            instruments_file = self.qlib_data_path / "instruments" / "all.txt"
            logger.info(f"读取instruments文件: {instruments_file}")
            
            available_symbols = set()
            
            with open(instruments_file, 'r') as f:
                for line in f:
                    parts = line.strip().split('\t')
                    if parts:
                        available_symbols.add(parts[0].upper())
            
            logger.info(f"读取到 {len(available_symbols)} 个可用股票")
            
            # 过滤出实际存在的股票
            valid_symbols = [s for s in self.symbols if s in available_symbols]
            if len(valid_symbols) != len(self.symbols):
                missing = set(self.symbols) - set(valid_symbols)
                logger.warning("部分股票不存在", missing=list(missing))
            
            self.symbols = valid_symbols
            
            # 模拟加载最近的交易日数据
            # 这里我们生成一些基准价格，实际中可以从qlib数据读取
            base_prices = {
                "AAPL": 150.0, "GOOGL": 2800.0, "MSFT": 300.0, "AMZN": 3200.0,
                "TSLA": 800.0, "NVDA": 450.0, "NFLX": 400.0,
                "AMD": 100.0, "CRM": 250.0, "ADBE": 600.0, "PYPL": 80.0,
                "INTC": 50.0, "CSCO": 55.0
            }
            
            # 为每个股票生成基础数据
            for symbol in self.symbols:
                base_price = base_prices.get(symbol, 100.0)
                
                # 生成前一交易日的收盘价
                prev_close = base_price * (1 + random.uniform(-0.02, 0.02))
                
                self.daily_data[symbol] = {
                    'prev_close': prev_close,
                    'day_target': prev_close * (1 + random.uniform(-0.08, 0.08)),  # 增加到8%的日内目标变化
                    'volume_total': random.randint(1000000, 10000000),
                    'current_price': prev_close,
                    'day_high': prev_close,
                    'day_low': prev_close,
                    'volume_accumulated': 0
                }
            
            logger.info("历史数据加载完成", symbols=len(self.symbols), valid_symbols=self.symbols)
            
        except Exception as e:
            logger.error("加载历史数据失败", error=str(e))
            raise
    
    def generate_minute_bar(self, symbol: str, minute: int) -> Dict:
        """生成单个股票的分钟K线数据"""
        try:
            data = self.daily_data[symbol]
            
            # 计算当前分钟在交易日中的进度
            trading_minutes = self.market_close - self.market_open
            progress = (minute - self.market_open) / trading_minutes
            
            # 生成价格 - 朝向日终目标价格缓慢移动
            target_price = data['day_target']
            current_price = data['current_price']
            
            # 确保价格有效性
            if not pd.notna(current_price) or not pd.notna(target_price) or current_price <= 0 or target_price <= 0:
                # 使用基础价格重置
                base_prices = {
                    "AAPL": 150.0, "GOOGL": 2800.0, "MSFT": 300.0, "AMZN": 3200.0,
                    "TSLA": 800.0, "NVDA": 450.0, "NFLX": 400.0,
                    "AMD": 100.0, "CRM": 250.0, "ADBE": 600.0, "PYPL": 80.0,
                    "INTC": 50.0, "CSCO": 55.0
                }
                base_price = base_prices.get(symbol, 100.0)
                current_price = base_price
                target_price = base_price * (1 + random.uniform(-0.05, 0.05))
                data['current_price'] = current_price
                data['day_target'] = target_price
                print(f"重置{symbol}价格: current={current_price:.2f}, target={target_price:.2f}")
            
            # 调试日志
            if minute % 10 == 0:  # 每10分钟打印一次
                print(f"生成{symbol}第{minute}分钟数据: current_price={current_price}, target_price={target_price}")
            
            # 添加随机波动 - 增加波动性让信号更容易触发
            volatility = 0.02  # 从1%提升到2%
            price_change = random.gauss(0, volatility)
            
            # 朝向目标价格的趋势 - 增加趋势强度
            if abs(target_price - current_price) > 0.01:  # 避免除零
                trend = (target_price - current_price) / current_price * 0.5 * progress  # 从0.3提升到0.5
            else:
                trend = 0
            
            # 新价格
            new_price = current_price * (1 + price_change + trend)
            
            # 生成OHLC - 增加日内波动
            high = new_price * (1 + abs(random.gauss(0, 0.008)))  # 从0.005提升到0.008
            low = new_price * (1 - abs(random.gauss(0, 0.008)))   # 从0.005提升到0.008
            open_price = current_price
            close_price = new_price
            
            # 确保OHLC逻辑正确
            high = max(high, open_price, close_price)
            low = min(low, open_price, close_price)
            
            # 生成成交量 - 开盘和收盘时段更大
            base_volume = data['volume_total'] / trading_minutes
            if minute - self.market_open < 30 or self.market_close - minute < 30:
                volume_multiplier = random.uniform(1.5, 3.0)  # 开盘收盘放量
            else:
                volume_multiplier = random.uniform(0.5, 1.5)  # 正常时段
            
            volume = int(base_volume * volume_multiplier)
            
            # 计算VWAP - 修复可能的None值
            data['volume_accumulated'] += volume
            
            # 简化VWAP计算，确保不会出现None
            if data['volume_accumulated'] > 0:
                # 更简单的VWAP近似：使用典型价格
                vwap = (high + low + close_price) / 3
            else:
                vwap = close_price
            
            # 确保vwap是有效数值
            if vwap is None or not isinstance(vwap, (int, float)):
                vwap = close_price
            
            # 更新数据
            data['current_price'] = close_price
            data['day_high'] = max(data['day_high'], high)
            data['day_low'] = min(data['day_low'], low)
            
            # 构造K线数据 - 确保所有数值都有效
            def safe_round(value, digits=2):
                """安全的数值取整，确保不会返回None"""
                if value is None or not isinstance(value, (int, float)):
                    return 0.0
                try:
                    return round(float(value), digits)
                except (ValueError, TypeError):
                    return 0.0
            
            bar_data = {
                "symbol": symbol,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "open": safe_round(open_price),
                "high": safe_round(high),
                "low": safe_round(low),
                "close": safe_round(close_price),
                "volume": max(0, int(volume)),  # 确保volume为正整数
                "vwap": safe_round(vwap),
                "trades_count": random.randint(50, 500)
            }
            
            return bar_data
            
        except Exception as e:
            logger.error("生成分钟K线失败", symbol=symbol, error=str(e))
            raise
    
    async def send_market_data(self, minute: int):
        """发送市场数据到Kafka"""
        try:
            market_data = []
            
            # 为每个股票生成分钟数据
            for symbol in self.symbols:
                bar_data = self.generate_minute_bar(symbol, minute)
                market_data.append(bar_data)
            
            # 发送到Kafka
            if self.kafka_producer:
                await self.kafka_producer.send_message(
                    topic=self.market_topic,
                    payload={
                        "bars": market_data,
                        "market_minute": minute,
                        "total_symbols": len(market_data)
                    },
                    source="mock_data_generator",
                    trace_id=f"mock_data_{int(datetime.now().timestamp())}"
                )

                self.last_publish_time = datetime.now(timezone.utc)
                self.last_error = None
                logger.info("市场数据已发送",
                           minute=minute,
                           symbols=len(market_data),
                           topic=self.market_topic)
            else:
                logger.warning("Kafka生产者未初始化")

        except Exception as e:
            self.last_error = str(e)
            logger.error("发送市场数据失败", error=str(e))
    
    async def simulate_trading_day(self):
        """模拟一个交易日"""
        try:
            print("开始模拟交易日...")
            logger.info("开始模拟交易日", 
                       market_open=f"{self.market_open//60:02d}:{self.market_open%60:02d}",
                       market_close=f"{self.market_close//60:02d}:{self.market_close%60:02d}")
            
            # 重置日内数据
            print("重置日内数据...")
            for symbol in self.symbols:
                data = self.daily_data[symbol]
                data['current_price'] = data['prev_close']
                data['day_high'] = data['prev_close']
                data['day_low'] = data['prev_close']
                data['volume_accumulated'] = 0
            
            # 模拟交易时间
            current_minute = self.market_open
            print(f"开始模拟交易时间，从 {current_minute} 到 {self.market_close}")
            
            while current_minute < self.market_close:
                print(f"发送第 {current_minute} 分钟数据...")
                # 发送当前分钟的数据
                await self.send_market_data(current_minute)
                print(f"第 {current_minute} 分钟数据发送完成")
                
                # 等待下一分钟 (实际可以设置更短的间隔用于测试)
                await asyncio.sleep(1)  # 1秒模拟1分钟
                
                current_minute += 1
            
            print("交易日模拟完成")
            logger.info("交易日模拟完成")
            
        except Exception as e:
            logger.error("模拟交易日失败", error=str(e))
    
    async def run_continuous(self):
        """持续运行模式"""
        try:
            self.running = True
            print("进入run_continuous方法")
            logger.info("Mock Data Generator启动 - 持续运行模式")
            
            while True:
                print("开始模拟交易日...")
                # 模拟一个交易日
                await self.simulate_trading_day()
                print("交易日模拟完成")
                
                # 准备下一交易日
                print("准备下一交易日...")
                logger.info("准备下一交易日...")
                for symbol in self.symbols:
                    data = self.daily_data[symbol]
                    # 当日收盘价成为下一日开盘价，确保价格有效
                    current_price = data['current_price']
                    if pd.isna(current_price) or current_price <= 0:
                        # 如果价格无效，使用基础价格
                        base_prices = {
                            "AAPL": 150.0, "GOOGL": 2800.0, "MSFT": 300.0, "AMZN": 3200.0,
                            "TSLA": 800.0, "NVDA": 450.0, "NFLX": 400.0,
                            "AMD": 100.0, "CRM": 250.0, "ADBE": 600.0, "PYPL": 80.0,
                            "INTC": 50.0, "CSCO": 55.0
                        }
                        current_price = base_prices.get(symbol, 100.0)
                        print(f"修复{symbol}的无效价格，设置为{current_price}")
                    
                    data['prev_close'] = current_price
                    # 生成新的日目标价格
                    data['day_target'] = data['prev_close'] * (1 + random.uniform(-0.05, 0.05))
                    data['volume_total'] = random.randint(1000000, 10000000)
                
                print("等待10秒后开始下一交易日...")
                # 交易日间隔 (可以设置更短用于测试)
                await asyncio.sleep(10)  # 10秒后开始下一交易日
                
        except Exception as e:
            self.last_error = str(e)
            self.running = False
            logger.error("持续运行失败", error=str(e))
    
    async def cleanup(self):
        """清理资源"""
        try:
            self.running = False
            if self.kafka_producer:
                await self.kafka_producer.stop()
                self.kafka_producer = None
            await self.health_server.stop()
            logger.info("MockDataGenerator清理完成")
        except Exception as e:
            self.last_error = str(e)
            logger.error("清理失败", error=str(e))

    def _health_status(self) -> Dict[str, Any]:
        status = "healthy" if self.running else "starting"
        if self.last_error:
            status = "warning"

        details: Dict[str, Any] = {
            "service": "mock_data_generator",
            "running": self.running,
            "topic": self.market_topic,
            "symbols": len(self.symbols),
            "last_publish_time": self._format_dt(self.last_publish_time),
        }

        if self.last_error:
            details["last_error"] = self.last_error

        filtered = {k: v for k, v in details.items() if v is not None}
        filtered["status"] = status
        return filtered

    @staticmethod
    def _format_dt(value: Optional[datetime]) -> Optional[str]:
        if not value:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()


async def main():
    """主函数"""

    parser = argparse.ArgumentParser(description="Mock data generator for development and testing")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8002,
        help="HTTP port for health checks (default: 8002)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging",
    )

    args = parser.parse_args()

    import logging

    log_level = "DEBUG" if args.verbose else "INFO"
    logging.basicConfig(level=getattr(logging, log_level), format='%(asctime)s [%(levelname)s] %(message)s')

    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer(),
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    generator: Optional[MockDataGenerator] = None

    try:
        logger.info("创建Mock Data Generator", env=args.env, port=args.port)
        generator = MockDataGenerator(env=args.env, port=args.port)

        await generator.initialize()
        await generator.health_server.start()
        generator.running = True

        logger.info(
            "Mock Data Generator运行中",
            env=args.env,
            topic=generator.market_topic,
            health_endpoint=f"http://localhost:{args.port}/health",
        )

        await generator.run_continuous()

    except KeyboardInterrupt:
        logger.info("收到停止信号")
    except Exception as e:
        if generator:
            generator.last_error = str(e)
        logger.error("运行失败", error=str(e), exc_info=True)
    finally:
        if generator:
            await generator.cleanup()


if __name__ == "__main__":
    print("开始执行main函数...")
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"main函数执行失败: {e}")
        import traceback
        traceback.print_exc()
