"""Tiger 券商执行适配器"""
import asyncio
from datetime import datetime
from typing import Dict, Optional, Set
from enum import Enum
import structlog
from tigeropen.tiger_open_config import TigerOpenConfig
from tigeropen.trade.trade_client import TradeClient
from tigeropen.common.consts import Market, OrderType, OrderStatus
from tigeropen.trade.request.model import AccountsParams, OrdersParams

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope

logger = structlog.get_logger()


class OrderState(Enum):
    """订单状态"""
    PENDING = "pending"
    SUBMITTED = "submitted"
    PARTIAL = "partial"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class TigerAdapter:
    """
    Tiger 券商执行适配器
    
    功能：
    1. 订单执行和管理
    2. 状态跟踪和同步
    3. 幂等性保证 (client_oid)
    4. 自动重连和对账
    """
    
    def __init__(self, config: TradingConfig):
        self.config = config
        
        # Kafka 客户端
        self.producer = AsyncProducer(config)
        self.order_consumer: Optional[AsyncConsumer] = None
        
        # Tiger API 配置
        self.tiger_config = TigerOpenConfig(sandbox_debug=config.env.tiger_sandbox)
        self.tiger_config.app_key = config.env.tiger_app_key
        self.tiger_config.app_secret = config.env.tiger_app_secret
        self.tiger_config.private_key_path = config.env.tiger_private_key_path
        self.tiger_config.account = config.env.tiger_account
        
        # 交易客户端
        self.trade_client = TradeClient(self.tiger_config)
        
        # 订单管理
        self.orders: Dict[str, Dict] = {}  # client_oid -> order
        self.broker_oid_map: Dict[str, str] = {}  # broker_oid -> client_oid
        self.pending_orders: Set[str] = set()
        
        # 账户信息
        self.account_info: Optional[Dict] = None
        
        # 运行状态
        self.running = False
        self._monitor_task: Optional[asyncio.Task] = None
        
        logger.info("Tiger adapter initialized",
                   sandbox=config.env.tiger_sandbox,
                   account=config.env.tiger_account)
    
    async def start(self):
        """启动适配器"""
        await self.producer.start()
        
        # 获取账户信息
        await self._update_account_info()
        
        # 启动订单消费者
        await self._start_order_consumer()
        
        # 启动监控任务
        self.running = True
        self._monitor_task = asyncio.create_task(self._monitor_loop())
        
        logger.info("Tiger adapter started")
    
    async def stop(self):
        """停止适配器"""
        self.running = False
        
        if self._monitor_task:
            self._monitor_task.cancel()
        
        if self.order_consumer:
            await self.order_consumer.stop()
        
        await self.producer.stop()
        
        logger.info("Tiger adapter stopped")
    
    async def _update_account_info(self):
        """更新账户信息"""
        try:
            accounts = self.trade_client.get_accounts()
            if accounts:
                self.account_info = {
                    "account_id": accounts[0].account,
                    "cash": float(accounts[0].cash),
                    "buying_power": float(accounts[0].buying_power),
                    "total_value": float(accounts[0].net_liquidation)
                }
                logger.info("Account info updated", account=self.account_info)
        except Exception as e:
            logger.error("Failed to update account info", error=str(e))
    
    async def _start_order_consumer(self):
        """启动订单消费者"""
        order_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='orders'
        )
        
        self.order_consumer = AsyncConsumer(
            self.config,
            [order_topic],
            "tiger_adapter",
            self._handle_order
        )
        
        await self.order_consumer.start()
    
    async def _handle_order(self, envelope: MessageEnvelope):
        """处理订单请求"""
        try:
            order_request = envelope.payload
            client_oid = order_request['client_oid']
            
            # 检查幂等性
            if client_oid in self.orders:
                logger.warning("Duplicate order", client_oid=client_oid)
                return
            
            # 在实盘环境做额外检查
            if self.config.env.env == "live":
                if not self._validate_live_order(order_request):
                    await self._reject_order(order_request, "Live validation failed")
                    return
            
            # 执行订单
            await self._execute_order(order_request)
            
        except Exception as e:
            logger.error("Failed to handle order", error=str(e))
    
    def _validate_live_order(self, order: Dict) -> bool:
        """实盘订单验证"""
        # 检查策略白名单
        if order.get('strategy') not in self.config.risk.strategy_whitelist:
            logger.warning("Strategy not whitelisted",
                         strategy=order.get('strategy'))
            return False
        
        # 检查订单大小
        if order['quantity'] > 10000:
            logger.warning("Order too large", quantity=order['quantity'])
            return False
        
        return True
    
    async def _execute_order(self, order_request: Dict):
        """执行订单"""
        client_oid = order_request['client_oid']
        
        try:
            # 构建 Tiger 订单
            tiger_order = self._build_tiger_order(order_request)
            
            # 记录订单
            self.orders[client_oid] = {
                **order_request,
                "status": OrderState.PENDING.value,
                "submit_time": datetime.utcnow().isoformat()
            }
            self.pending_orders.add(client_oid)
            
            # 提交订单
            result = self.trade_client.place_order(tiger_order)
            
            if result and result.id:
                broker_oid = str(result.id)
                self.broker_oid_map[broker_oid] = client_oid
                self.orders[client_oid]["broker_oid"] = broker_oid
                self.orders[client_oid]["status"] = OrderState.SUBMITTED.value
                
                # 发送订单确认
                await self._send_order_update(client_oid, OrderState.SUBMITTED)
                
                logger.info("Order submitted",
                          client_oid=client_oid,
                          broker_oid=broker_oid,
                          symbol=order_request['symbol'])
            else:
                await self._reject_order(order_request, "Failed to submit")
                
        except Exception as e:
            logger.error("Failed to execute order",
                       client_oid=client_oid,
                       error=str(e))
            await self._reject_order(order_request, str(e))
    
    def _build_tiger_order(self, order_request: Dict):
        """构建 Tiger 订单对象"""
        from tigeropen.trade.domain.order import Order
        
        order = Order()
        order.account = self.tiger_config.account
        order.symbol = order_request['symbol']
        order.action = order_request['side'].upper()  # BUY/SELL
        order.quantity = order_request['quantity']
        order.market = Market.US
        
        # 订单类型
        if order_request['order_type'] == 'market':
            order.order_type = OrderType.MKT
        elif order_request['order_type'] == 'limit':
            order.order_type = OrderType.LMT
            order.limit_price = order_request.get('price', 0)
        
        # 客户端订单ID
        order.client_oid = order_request['client_oid']
        
        return order
    
    async def _reject_order(self, order_request: Dict, reason: str):
        """拒绝订单"""
        client_oid = order_request['client_oid']
        
        self.orders[client_oid] = {
            **order_request,
            "status": OrderState.REJECTED.value,
            "reject_reason": reason,
            "reject_time": datetime.utcnow().isoformat()
        }
        
        await self._send_order_update(client_oid, OrderState.REJECTED)
        
        logger.warning("Order rejected",
                      client_oid=client_oid,
                      reason=reason)
    
    async def _send_order_update(self, client_oid: str, status: OrderState):
        """发送订单状态更新"""
        order = self.orders.get(client_oid)
        if not order:
            return
        
        update = {
            "client_oid": client_oid,
            "broker_oid": order.get("broker_oid"),
            "status": status.value,
            "symbol": order['symbol'],
            "side": order['side'],
            "quantity": order['quantity'],
            "update_time": datetime.utcnow().isoformat()
        }
        
        # 根据状态选择 topic
        if status == OrderState.FILLED:
            topic = self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type='fills'
            )
        else:
            topic = self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type='orders'
            )
        
        await self.producer.send_message(
            topic=topic,
            payload=update,
            key=order['symbol'],
            source="tiger_adapter"
        )
    
    async def _monitor_loop(self):
        """监控循环"""
        while self.running:
            try:
                await asyncio.sleep(5)  # 5秒检查一次
                
                # 更新订单状态
                await self._update_order_status()
                
                # 对账
                await self._reconcile_orders()
                
                # 更新账户信息
                if asyncio.get_event_loop().time() % 60 < 5:  # 每分钟更新
                    await self._update_account_info()
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Monitor loop error", error=str(e))
    
    async def _update_order_status(self):
        """更新订单状态"""
        if not self.pending_orders:
            return
        
        try:
            # 批量查询订单状态
            order_ids = [
                self.orders[cid].get("broker_oid")
                for cid in self.pending_orders
                if self.orders[cid].get("broker_oid")
            ]
            
            if not order_ids:
                return
            
            params = OrdersParams()
            params.order_ids = order_ids
            orders = self.trade_client.get_orders(params)
            
            for order in orders:
                broker_oid = str(order.id)
                client_oid = self.broker_oid_map.get(broker_oid)
                
                if not client_oid:
                    continue
                
                # 更新状态
                old_status = self.orders[client_oid]["status"]
                new_status = self._map_order_status(order.status)
                
                if old_status != new_status.value:
                    self.orders[client_oid]["status"] = new_status.value
                    
                    # 发送更新
                    await self._send_order_update(client_oid, new_status)
                    
                    # 处理成交
                    if new_status == OrderState.FILLED:
                        await self._handle_fill(client_oid, order)
                        self.pending_orders.discard(client_oid)
                    elif new_status in [OrderState.CANCELLED, OrderState.REJECTED]:
                        self.pending_orders.discard(client_oid)
                    
                    logger.info("Order status updated",
                              client_oid=client_oid,
                              old_status=old_status,
                              new_status=new_status.value)
                    
        except Exception as e:
            logger.error("Failed to update order status", error=str(e))
    
    def _map_order_status(self, tiger_status: str) -> OrderState:
        """映射 Tiger 订单状态"""
        status_map = {
            OrderStatus.PENDING_NEW: OrderState.PENDING,
            OrderStatus.NEW: OrderState.SUBMITTED,
            OrderStatus.PARTIALLY_FILLED: OrderState.PARTIAL,
            OrderStatus.FILLED: OrderState.FILLED,
            OrderStatus.CANCELLED: OrderState.CANCELLED,
            OrderStatus.REJECTED: OrderState.REJECTED,
            OrderStatus.EXPIRED: OrderState.CANCELLED
        }
        
        return status_map.get(tiger_status, OrderState.PENDING)
    
    async def _handle_fill(self, client_oid: str, tiger_order):
        """处理成交"""
        order = self.orders[client_oid]
        
        fill = {
            "fill_id": f"FILL_{datetime.utcnow().strftime('%Y%m%d%H%M%S')}_{client_oid}",
            "client_oid": client_oid,
            "broker_oid": order.get("broker_oid"),
            "symbol": order['symbol'],
            "side": order['side'],
            "fill_price": float(tiger_order.avg_fill_price or 0),
            "fill_quantity": int(tiger_order.filled_quantity or 0),
            "commission": float(tiger_order.commission or 0),
            "fill_time": datetime.utcnow().isoformat(),
            "strategy": order.get('strategy')
        }
        
        # 发送成交记录
        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='fills'
        )
        
        await self.producer.send_message(
            topic=topic,
            payload=fill,
            key=order['symbol'],
            source="tiger_adapter"
        )
        
        logger.info("Fill processed",
                   client_oid=client_oid,
                   symbol=order['symbol'],
                   price=fill['fill_price'],
                   quantity=fill['fill_quantity'])
    
    async def _reconcile_orders(self):
        """订单对账"""
        # 检查长时间未更新的订单
        now = datetime.utcnow()
        
        for client_oid in list(self.pending_orders):
            order = self.orders.get(client_oid)
            if not order:
                continue
            
            submit_time = datetime.fromisoformat(order.get('submit_time', now.isoformat()))
            
            # 超过10分钟未成交
            if (now - submit_time).total_seconds() > 600:
                logger.warning("Order timeout, cancelling",
                             client_oid=client_oid)
                await self._cancel_order(client_oid)
    
    async def _cancel_order(self, client_oid: str):
        """取消订单"""
        order = self.orders.get(client_oid)
        if not order:
            return
        
        broker_oid = order.get("broker_oid")
        if not broker_oid:
            return
        
        try:
            result = self.trade_client.cancel_order(broker_oid)
            
            if result:
                self.orders[client_oid]["status"] = OrderState.CANCELLED.value
                await self._send_order_update(client_oid, OrderState.CANCELLED)
                self.pending_orders.discard(client_oid)
                
                logger.info("Order cancelled", client_oid=client_oid)
                
        except Exception as e:
            logger.error("Failed to cancel order",
                       client_oid=client_oid,
                       error=str(e))


async def main():
    """主函数"""
    config = TradingConfig.load()
    config.service.name = "tiger_adapter"
    
    adapter = TigerAdapter(config)
    
    try:
        await adapter.start()
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down Tiger adapter...")
        await adapter.stop()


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