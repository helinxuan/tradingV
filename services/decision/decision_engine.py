"""风控决策引擎"""
import asyncio
from datetime import datetime
from typing import Dict, List, Optional, Set
from dataclasses import dataclass
import structlog
from infrastructure.clickhouse.client import ClickHouseClient

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope

logger = structlog.get_logger()


@dataclass
class Position:
    """持仓信息"""
    symbol: str
    quantity: int
    avg_cost: float
    market_value: float
    unrealized_pnl: float


@dataclass
class RiskMetrics:
    """风险指标"""
    total_exposure: float
    max_drawdown: float
    sharpe_ratio: float
    var_95: float


class DecisionEngine:
    """
    风控决策引擎
    
    功能：
    1. 信号转换为可执行订单
    2. 预交易风控检查
    3. 仓位管理和风险控制
    4. 订单路由和优化
    """
    
    def __init__(self, config: TradingConfig):
        self.config = config
        
        # Kafka 客户端
        self.producer = AsyncProducer(config)
        self.signal_consumer: Optional[AsyncConsumer] = None
        
        # ClickHouse 客户端
        self.ch_client = ClickHouseClient(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_port,
            database=config.env.clickhouse_database,
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password
        )
        
        # 风控配置
        self.risk_config = config.risk
        
        # 持仓管理
        self.positions: Dict[str, Position] = {}
        self.total_capital = 1000000.0  # 总资金
        self.available_capital = 1000000.0
        
        # 订单管理
        self.pending_orders: Dict[str, Dict] = {}
        self.order_sequence = 0
        
        # 风险指标
        self.risk_metrics = RiskMetrics(
            total_exposure=0.0,
            max_drawdown=0.0,
            sharpe_ratio=0.0,
            var_95=0.0
        )
        
        # 交易统计
        self.daily_order_count = 0
        self.minute_order_count = 0
        self.last_minute_reset = datetime.utcnow()
        
        logger.info("Decision engine initialized")
    
    async def start(self):
        """启动决策引擎"""
        await self.producer.start()
        
        # 加载持仓
        await self._load_positions()
        
        # 启动信号消费者
        await self._start_signal_consumer()
        
        # 启动风险监控
        asyncio.create_task(self._risk_monitor_loop())
        
        logger.info("Decision engine started")
    
    async def stop(self):
        """停止决策引擎"""
        if self.signal_consumer:
            await self.signal_consumer.stop()
        
        await self.producer.stop()
        self.ch_client.disconnect()
        
        logger.info("Decision engine stopped")
    
    async def _load_positions(self):
        """从数据库加载持仓"""
        query = """
        SELECT symbol, quantity, avg_cost, market_value, unrealized_pnl
        FROM trading.positions_snapshot
        WHERE timestamp = (
            SELECT max(timestamp) FROM trading.positions_snapshot
        )
        """
        
        try:
            results = self.ch_client.execute(query)
            
            for row in results:
                position = Position(
                    symbol=row[0],
                    quantity=row[1],
                    avg_cost=row[2],
                    market_value=row[3],
                    unrealized_pnl=row[4]
                )
                self.positions[position.symbol] = position
            
            # 计算已用资金
            self.available_capital = self.total_capital - sum(
                p.market_value for p in self.positions.values()
            )
            
            logger.info(f"Loaded {len(self.positions)} positions")
            
        except Exception as e:
            logger.error("Failed to load positions", error=str(e))
    
    async def _start_signal_consumer(self):
        """启动信号消费者"""
        signal_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='signals',
            strategy='all'  # 订阅所有策略信号
        )
        
        self.signal_consumer = AsyncConsumer(
            self.config,
            [signal_topic],
            "decision_engine",
            self._handle_signal
        )
        
        await self.signal_consumer.start()
    
    async def _handle_signal(self, envelope: MessageEnvelope):
        """处理交易信号"""
        try:
            signal = envelope.payload
            
            logger.info("Signal received",
                       symbol=signal['symbol'],
                       type=signal['signal_type'],
                       strength=signal['signal_strength'])
            
            # 风控检查
            risk_check = await self._pre_trade_risk_check(signal)
            if not risk_check['passed']:
                logger.warning("Risk check failed",
                             symbol=signal['symbol'],
                             reason=risk_check['reason'])
                return
            
            # 生成订单
            order = await self._generate_order(signal)
            if order:
                # 发送订单
                await self._send_order(order)
                
        except Exception as e:
            logger.error("Failed to handle signal", error=str(e))
    
    async def _pre_trade_risk_check(self, signal: Dict) -> Dict:
        """预交易风控检查"""
        symbol = signal['symbol']
        target_position = signal['target_position']
        
        # 1. 检查黑名单
        if symbol in self.risk_config.symbol_blacklist:
            return {"passed": False, "reason": "Symbol in blacklist"}
        
        # 2. 检查白名单
        if self.risk_config.symbol_whitelist and symbol not in self.risk_config.symbol_whitelist:
            return {"passed": False, "reason": "Symbol not in whitelist"}
        
        # 3. 检查单股仓位限制
        current_position = self.positions.get(symbol, Position(symbol, 0, 0, 0, 0))
        new_position_value = abs(target_position) * self.total_capital
        
        if new_position_value > self.risk_config.max_position_single * self.total_capital:
            return {"passed": False, "reason": "Exceeds single position limit"}
        
        # 4. 检查总仓位限制
        total_exposure = sum(p.market_value for p in self.positions.values())
        if total_exposure + new_position_value > self.risk_config.max_position_total * self.total_capital:
            return {"passed": False, "reason": "Exceeds total position limit"}
        
        # 5. 检查回撤限制
        if self.risk_metrics.max_drawdown > self.risk_config.max_drawdown_pct:
            return {"passed": False, "reason": "Max drawdown exceeded"}
        
        # 6. 检查订单频率限制
        if await self._check_order_frequency():
            return {"passed": False, "reason": "Order frequency limit exceeded"}
        
        # 7. 检查资金可用性
        if new_position_value > self.available_capital:
            return {"passed": False, "reason": "Insufficient capital"}
        
        return {"passed": True, "reason": "All checks passed"}
    
    async def _check_order_frequency(self) -> bool:
        """检查订单频率"""
        now = datetime.utcnow()
        
        # 重置分钟计数器
        if (now - self.last_minute_reset).total_seconds() > 60:
            self.minute_order_count = 0
            self.last_minute_reset = now
        
        # 检查每分钟限制
        if self.minute_order_count >= self.risk_config.max_orders_per_minute:
            return True
        
        # 检查每日限制
        if self.daily_order_count >= self.risk_config.max_orders_per_day:
            return True
        
        return False
    
    async def _generate_order(self, signal: Dict) -> Optional[Dict]:
        """生成订单"""
        symbol = signal['symbol']
        signal_type = signal['signal_type']
        target_position = signal['target_position']
        
        # 获取当前持仓
        current_position = self.positions.get(symbol, Position(symbol, 0, 0, 0, 0))
        
        # 计算目标数量
        target_quantity = int(target_position * self.total_capital / self._get_current_price(symbol))
        quantity_diff = target_quantity - current_position.quantity
        
        if abs(quantity_diff) < 1:
            return None  # 数量太小，不下单
        
        # 生成订单
        order = {
            "client_oid": self._generate_order_id(),
            "symbol": symbol,
            "side": "buy" if quantity_diff > 0 else "sell",
            "order_type": "market",  # 简化：使用市价单
            "quantity": abs(quantity_diff),
            "strategy": signal.get('strategy', 'unknown'),
            "signal_id": signal.get('trace_id', ''),
            "signal_strength": signal['signal_strength'],
            "create_time": datetime.utcnow().isoformat()
        }
        
        # 更新计数器
        self.minute_order_count += 1
        self.daily_order_count += 1
        
        return order
    
    def _generate_order_id(self) -> str:
        """生成订单ID"""
        self.order_sequence += 1
        return f"ORD_{datetime.utcnow().strftime('%Y%m%d')}_{self.order_sequence:06d}"
    
    def _get_current_price(self, symbol: str) -> float:
        """获取当前价格"""
        # 简化：从最新市场数据获取
        query = f"""
        SELECT close FROM market.bars_1m_core
        WHERE symbol = '{symbol}'
        ORDER BY timestamp DESC
        LIMIT 1
        """
        
        try:
            result = self.ch_client.execute(query)
            if result:
                return float(result[0][0])
        except Exception as e:
            logger.error(f"Failed to get price for {symbol}", error=str(e))
        
        return 100.0  # 默认价格
    
    async def _send_order(self, order: Dict):
        """发送订单"""
        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='orders'
        )
        
        await self.producer.send_message(
            topic=topic,
            payload=order,
            key=order['symbol'],
            source="decision_engine"
        )
        
        # 记录待处理订单
        self.pending_orders[order['client_oid']] = order
        
        logger.info("Order sent",
                   client_oid=order['client_oid'],
                   symbol=order['symbol'],
                   side=order['side'],
                   quantity=order['quantity'])
    
    async def _risk_monitor_loop(self):
        """风险监控循环"""
        while True:
            try:
                await asyncio.sleep(60)  # 每分钟检查一次
                
                # 更新风险指标
                await self._update_risk_metrics()
                
                # 检查止损
                await self._check_stop_loss()
                
                # 检查异常
                await self._check_anomalies()
                
            except Exception as e:
                logger.error("Risk monitor error", error=str(e))
    
    async def _update_risk_metrics(self):
        """更新风险指标"""
        # 计算总暴露
        self.risk_metrics.total_exposure = sum(
            p.market_value for p in self.positions.values()
        ) / self.total_capital
        
        # 计算回撤
        total_pnl = sum(p.unrealized_pnl for p in self.positions.values())
        if total_pnl < 0:
            self.risk_metrics.max_drawdown = abs(total_pnl) / self.total_capital
        
        logger.info("Risk metrics updated",
                   exposure=self.risk_metrics.total_exposure,
                   drawdown=self.risk_metrics.max_drawdown)
    
    async def _check_stop_loss(self):
        """检查止损"""
        for symbol, position in self.positions.items():
            loss_pct = -position.unrealized_pnl / (position.quantity * position.avg_cost)
            
            if loss_pct > self.risk_config.stop_loss_pct:
                # 触发止损
                await self._trigger_stop_loss(symbol, position)
    
    async def _trigger_stop_loss(self, symbol: str, position: Position):
        """触发止损"""
        stop_loss_order = {
            "client_oid": self._generate_order_id(),
            "symbol": symbol,
            "side": "sell" if position.quantity > 0 else "buy",
            "order_type": "market",
            "quantity": abs(position.quantity),
            "reason": "stop_loss",
            "create_time": datetime.utcnow().isoformat()
        }
        
        await self._send_order(stop_loss_order)
        
        logger.warning("Stop loss triggered",
                      symbol=symbol,
                      loss_pct=position.unrealized_pnl / (position.quantity * position.avg_cost))
    
    async def _check_anomalies(self):
        """检查异常情况"""
        # 检查未成交订单
        for oid, order in list(self.pending_orders.items()):
            order_time = datetime.fromisoformat(order['create_time'])
            if (datetime.utcnow() - order_time).total_seconds() > 300:  # 5分钟未成交
                logger.warning("Order timeout", client_oid=oid)
                del self.pending_orders[oid]


async def main():
    """主函数"""
    config = TradingConfig.load()
    config.service.name = "decision_engine"
    
    engine = DecisionEngine(config)
    
    try:
        await engine.start()
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down decision engine...")
        await engine.stop()


if __name__ == "__main__":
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