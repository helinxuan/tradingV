"""Tiger API 数据采集器"""
import asyncio
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Set
import pandas as pd
from tigeropen.common.consts import Market, BarPeriod
from tigeropen.push.push_client import PushClient
from tigeropen.tiger_open_config import TigerOpenClientConfig
from tigeropen.trade.trade_client import TradeClient
from tigeropen.quote.quote_client import QuoteClient
import structlog

from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig
from configs.tiger_config import create_tiger_client_config

logger = structlog.get_logger()


class TigerCollector:
    """
    Tiger API 数据采集器
    
    功能：
    1. WebSocket 实时订阅分钟K线
    2. 处理停牌、拆股、并购等企业行动
    3. 数据质量检查和异常处理
    4. 自动重连机制
    """
    
    def __init__(self, config: TradingConfig, symbols: List[str]):
        self.config = config
        self.symbols = set(symbols)
        self.producer = AsyncProducer(config)
        
        # Tiger API 配置 - 使用新的配置文件方式
        self.tiger_config = create_tiger_client_config(config.env)
        
        # 客户端初始化
        self.quote_client = QuoteClient(self.tiger_config)
        self.push_client: Optional[PushClient] = None
        
        # 数据缓存
        self.last_bars: Dict[str, Dict] = {}
        self.halted_symbols: Set[str] = set()
        
        # 运行状态
        self.running = False
        self._reconnect_task: Optional[asyncio.Task] = None
        
        logger.info("Tiger collector initialized",
                   symbols_count=len(symbols),
                   sandbox=config.env.tiger_sandbox)
    
    async def start(self):
        """启动采集器"""
        await self.producer.start()
        self.running = True
        
        # 启动 WebSocket 连接
        await self._connect_websocket()
        
        # 订阅行情
        await self._subscribe_symbols()
        
        # 启动健康检查
        self._reconnect_task = asyncio.create_task(self._health_check_loop())
        
        logger.info("Tiger collector started")
    
    async def stop(self):
        """停止采集器"""
        self.running = False
        
        if self._reconnect_task:
            self._reconnect_task.cancel()
            
        if self.push_client:
            self.push_client.disconnect()
            
        await self.producer.stop()
        logger.info("Tiger collector stopped")
    
    async def _connect_websocket(self):
        """连接 WebSocket"""
        try:
            # 根据Tiger API文档，PushClient需要host和port参数
            # 生产环境使用: host='openapi.tigerfintech.com', port=443
            # 沙盒环境使用: host='openapi-sandbox.tigerfintech.com', port=443
            if hasattr(self.tiger_config, 'sandbox') and self.tiger_config.sandbox:
                host = 'openapi-sandbox.tigerfintech.com'
            else:
                host = 'openapi.tigerfintech.com'
            
            self.push_client = PushClient(
                host=host,
                port=443,
                use_ssl=True,
                client_config=self.tiger_config
            )
            
            # 注册回调
            self.push_client.quote_changed = self._on_quote_changed
            
            # 连接需要tiger_id和private_key
            self.push_client.connect(
                tiger_id=self.tiger_config.tiger_id,
                private_key=self.tiger_config.private_key
            )
            
            logger.info("WebSocket connected", host=host)
            
        except Exception as e:
            logger.error("Failed to connect WebSocket", error=str(e))
            raise
    
    async def _subscribe_symbols(self):
        """订阅股票行情"""
        try:
            # 批量订阅
            for symbol in self.symbols:
                self.push_client.subscribe_quote(
                    symbols=[symbol],
                    market=Market.US
                )
                
                # 订阅分钟K线
                self.push_client.subscribe_kline(
                    symbols=[symbol]
                )
            
            logger.info(f"Subscribed to {len(self.symbols)} symbols")
            
        except Exception as e:
            logger.error("Failed to subscribe symbols", error=str(e))
            raise
    
    def _on_quote_changed(self, push_data: Dict):
        """处理行情推送"""
        try:
            # 解析推送数据
            if push_data.get('type') == 'bar':
                asyncio.create_task(self._process_bar(push_data))
            elif push_data.get('type') == 'quote':
                asyncio.create_task(self._process_quote(push_data))
            elif push_data.get('type') == 'trade_status':
                asyncio.create_task(self._process_trade_status(push_data))
                
        except Exception as e:
            logger.error("Failed to process push data", 
                       error=str(e),
                       data=push_data)
    
    async def _process_bar(self, data: Dict):
        """处理K线数据"""
        try:
            symbol = data.get('symbol')
            bar = data.get('data', {})
            
            # 数据质量检查
            if not self._validate_bar(bar):
                logger.warning("Invalid bar data", symbol=symbol, bar=bar)
                return
            
            # 构建标准化K线数据
            bar_data = {
                "symbol": symbol,
                "timestamp": datetime.fromtimestamp(bar['time'] / 1000).isoformat(),
                "open": float(bar['open']),
                "high": float(bar['high']),
                "low": float(bar['low']),
                "close": float(bar['close']),
                "volume": int(bar['volume']),
                "vwap": float(bar.get('vwap', bar['close'])),
                "trades_count": int(bar.get('count', 0))
            }
            
            # 检查停牌
            if symbol in self.halted_symbols:
                bar_data['is_halted'] = True
            
            # 发送到 Kafka
            await self.producer.send_message(
                topic=self.config.kafka_topics.format(env=self.config.env.env, topic_type='market'),
                payload=bar_data,
                key=symbol,
                source="tiger_collector"
            )
            
            # 更新缓存
            self.last_bars[symbol] = bar_data
            
            logger.debug("Bar processed",
                       symbol=symbol,
                       timestamp=bar_data['timestamp'],
                       close=bar_data['close'])
            
        except Exception as e:
            logger.error("Failed to process bar",
                       symbol=data.get('symbol'),
                       error=str(e))
    
    async def _process_quote(self, data: Dict):
        """处理报价数据"""
        # 主要用于检测停牌状态
        symbol = data.get('symbol')
        quote = data.get('data', {})
        
        if quote.get('halted'):
            self.halted_symbols.add(symbol)
            logger.warning(f"Symbol halted: {symbol}")
        elif symbol in self.halted_symbols:
            self.halted_symbols.remove(symbol)
            logger.info(f"Symbol resumed: {symbol}")
    
    async def _process_trade_status(self, data: Dict):
        """处理交易状态变更"""
        symbol = data.get('symbol')
        status = data.get('status')
        
        event = {
            "event_type": "trade_status_change",
            "symbol": symbol,
            "status": status,
            "timestamp": datetime.utcnow().isoformat()
        }
        
        await self.producer.send_message(
            topic=self.config.kafka_topics.admin,
            payload=event,
            source="tiger_collector"
        )
        
        logger.info("Trade status changed",
                   symbol=symbol,
                   status=status)
    
    def _validate_bar(self, bar: Dict) -> bool:
        """验证K线数据质量"""
        required_fields = ['time', 'open', 'high', 'low', 'close', 'volume']
        
        # 检查必需字段
        for field in required_fields:
            if field not in bar:
                return False
        
        # 检查价格合理性
        if not (0 < bar['low'] <= bar['high'] and
                bar['low'] <= bar['open'] <= bar['high'] and
                bar['low'] <= bar['close'] <= bar['high']):
            return False
        
        # 检查成交量
        if bar['volume'] < 0:
            return False
        
        return True
    
    async def _health_check_loop(self):
        """健康检查和自动重连"""
        while self.running:
            try:
                await asyncio.sleep(30)  # 30秒检查一次
                
                # 检查连接状态
                if not self.push_client or not self.push_client.is_connected():
                    logger.warning("WebSocket disconnected, reconnecting...")
                    await self._reconnect()
                
                # 检查数据更新
                await self._check_data_freshness()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Health check error", error=str(e))
    
    async def _reconnect(self):
        """重新连接"""
        max_retries = 5
        retry_delay = 5
        
        for i in range(max_retries):
            try:
                if self.push_client:
                    self.push_client.disconnect()
                
                await asyncio.sleep(retry_delay * (i + 1))
                await self._connect_websocket()
                await self._subscribe_symbols()
                
                logger.info("Reconnected successfully")
                break
                
            except Exception as e:
                logger.error(f"Reconnect attempt {i+1} failed", error=str(e))
                
                if i == max_retries - 1:
                    logger.critical("Max reconnect attempts reached")
                    raise
    
    async def _check_data_freshness(self):
        """检查数据新鲜度"""
        now = datetime.utcnow()
        stale_threshold = timedelta(minutes=5)
        
        for symbol, last_bar in self.last_bars.items():
            last_time = datetime.fromisoformat(last_bar['timestamp'])
            
            if now - last_time > stale_threshold:
                logger.warning("Stale data detected",
                             symbol=symbol,
                             last_update=last_bar['timestamp'])
    
    async def add_symbols(self, symbols: List[str]):
        """动态添加订阅股票"""
        new_symbols = set(symbols) - self.symbols
        
        if new_symbols and self.push_client:
            for symbol in new_symbols:
                self.push_client.subscribe_quote(
                    symbols=[symbol],
                    market=Market.US
                )
                self.push_client.subscribe_kline(
                    symbols=[symbol]
                )
            
            self.symbols.update(new_symbols)
            logger.info(f"Added {len(new_symbols)} new symbols")
    
    async def remove_symbols(self, symbols: List[str]):
        """动态移除订阅股票"""
        remove_symbols = set(symbols) & self.symbols
        
        if remove_symbols and self.push_client:
            for symbol in remove_symbols:
                self.push_client.unsubscribe_quote(
                    symbols=[symbol],
                    market=Market.US
                )
                self.push_client.unsubscribe_kline(
                    symbols=[symbol],
                    market=Market.US
                )
            
            self.symbols -= remove_symbols
            logger.info(f"Removed {len(remove_symbols)} symbols")


async def main():
    """主函数"""
    # 加载配置
    config = TradingConfig.load()
    config.service.name = "tiger_collector"
    
    # 默认订阅股票列表
    symbols = ["AAPL", "GOOGL", "MSFT", "AMZN", "META", "NVDA", "TSLA"]
    
    # 创建并启动采集器
    collector = TigerCollector(config, symbols)
    
    try:
        await collector.start()
        # 保持服务运行
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down Tiger collector...")
        await collector.stop()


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