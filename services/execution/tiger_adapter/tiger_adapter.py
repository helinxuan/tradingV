"""Tiger 券商执行适配器"""
import argparse
import asyncio
import os
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional, Set
from uuid import uuid4

import structlog
from tigeropen.common.consts import Market, OrderStatus, OrderType
from tigeropen.trade.trade_client import TradeClient
from tigeropen.trade.request.model import OrdersParams

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope
from configs.tiger_config import create_tiger_client_config
from infrastructure.clickhouse.client import create_client
from services.common import ServiceHealthServer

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
    
    def __init__(self, config: TradingConfig, port: int = 8005):
        self.config = config
        self.port = port

        # Kafka 客户端
        self.producer = AsyncProducer(config)
        self.order_consumer: Optional[AsyncConsumer] = None

        # 环境模式：live 默认启用 Tiger API，可通过环境变量覆盖
        use_api_override = os.getenv("TRADING_USE_TIGER_API")
        if use_api_override is not None:
            self.use_tiger_api = use_api_override.lower() in {"1", "true", "yes"}
        else:
            self.use_tiger_api = config.env.env.lower() == "live"

        # Tiger API 配置 - 仅在实盘模式下初始化
        self.tiger_config = None
        self.trade_client: Optional[TradeClient] = None
        if self.use_tiger_api:
            self.tiger_config = create_tiger_client_config(config.env)
            self.trade_client = TradeClient(self.tiger_config)

        # ClickHouse 客户端用于参考价格查询
        self.ch_client = None
        try:
            self.ch_client = create_client(
                host=config.env.clickhouse_host,
                port=config.env.clickhouse_http_port,
                database=config.env.clickhouse_database,
                username=config.env.clickhouse_user,
                password=config.env.clickhouse_password,
            )
        except Exception as exc:  # pragma: no cover - 初始化失败时仅记录日志
            logger.warning("Failed to initialize ClickHouse client", error=str(exc))
            self.ch_client = None

        # 订单管理
        self.orders: Dict[str, Dict] = {}  # client_oid -> order
        self.broker_oid_map: Dict[str, str] = {}  # broker_oid -> client_oid
        self.pending_orders: Set[str] = set()

        # 模拟账户信息与持仓
        try:
            self.paper_initial_equity = float(os.getenv("TRADING_PAPER_EQUITY", "1000000"))
        except ValueError:
            self.paper_initial_equity = 1_000_000.0
        self._paper_account_template = {
            "account_id": os.getenv("TRADING_PAPER_ACCOUNT_ID", "PAPER"),
            "cash": self.paper_initial_equity,
            "buying_power": self.paper_initial_equity,
            "total_value": self.paper_initial_equity,
            "update_time": datetime.utcnow().isoformat(),
        }
        self.paper_positions: Dict[str, Dict[str, float]] = {}

        # 账户信息
        self.account_info: Optional[Dict] = None
        if not self.use_tiger_api:
            self.account_info = dict(self._paper_account_template)

        # 运行状态
        self.running = False
        self._monitor_task: Optional[asyncio.Task] = None
        self._last_account_refresh: float = 0.0
        self.start_time = datetime.now(timezone.utc)
        self.last_error: Optional[str] = None
        self.last_order_event: Optional[datetime] = None
        self.last_fill_event: Optional[datetime] = None
        self.last_monitor_time: Optional[datetime] = None

        self.health_server = ServiceHealthServer(self.port, self._health_status)

        logger.info(
            "Tiger adapter initialized",
            env=config.env.env,
            mode="tiger_api" if self.use_tiger_api else "simulation",
            config_path=config.env.tiger_config_props_path if self.use_tiger_api else None,
        )
    
    async def start(self):
        """启动适配器"""
        self.last_error = None
        await self.producer.start()

        # 获取账户信息
        if self.use_tiger_api:
            await self._update_account_info()
        elif self.account_info is None:
            self.account_info = dict(self._paper_account_template)

        # 启动订单消费者
        await self._start_order_consumer()

        # 启动监控任务
        self.running = True
        self.start_time = datetime.now(timezone.utc)
        self._monitor_task = asyncio.create_task(self._monitor_loop())

        await self.health_server.start()

        logger.info("Tiger adapter started", port=self.port)

    async def stop(self):
        """停止适配器"""
        self.running = False

        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
            
        if self.order_consumer:
            await self.order_consumer.stop()

        await self.producer.stop()

        await self.health_server.stop()

        logger.info("Tiger adapter stopped")
    
    async def _update_account_info(self):
        """更新账户信息"""
        if not self.use_tiger_api:
            if self.account_info is None:
                self.account_info = dict(self._paper_account_template)
            return

        if not self.trade_client:
            logger.warning("Trade client not initialized, skip account update")
            return

        try:
            accounts = self.trade_client.get_accounts()
            if accounts:
                self.account_info = {
                    "account_id": accounts[0].account,
                    "cash": float(accounts[0].cash),
                    "buying_power": float(accounts[0].buying_power),
                    "total_value": float(accounts[0].net_liquidation)
                }
                try:
                    loop = asyncio.get_running_loop()
                    self._last_account_refresh = loop.time()
                except RuntimeError:
                    self._last_account_refresh = 0.0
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
            self.last_order_event = datetime.now(timezone.utc)
            self.last_error = None

            # 检查幂等性
            if client_oid in self.orders:
                logger.warning("Duplicate order", client_oid=client_oid)
                return
            
            # 在实盘环境做额外检查
            if self.use_tiger_api and self.config.env.env == "live":
                if not self._validate_live_order(order_request):
                    await self._reject_order(order_request, "Live validation failed")
                    return

            # 执行订单
            await self._execute_order(order_request)

        except Exception as e:
            self.last_error = str(e)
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
            # 记录订单
            order_record = {
                **order_request,
                "status": OrderState.PENDING.value,
                "submit_time": datetime.utcnow().isoformat()
            }
            self.orders[client_oid] = order_record
            self.pending_orders.add(client_oid)

            if self.use_tiger_api:
                if not self.trade_client:
                    raise RuntimeError("Tiger trade client not available")

                # 构建 Tiger 订单并提交
                tiger_order = self._build_tiger_order(order_request)
                result = self.trade_client.place_order(tiger_order)

                if result and result.id:
                    broker_oid = str(result.id)
                    self.broker_oid_map[broker_oid] = client_oid
                    order_record["broker_oid"] = broker_oid
                    order_record["status"] = OrderState.SUBMITTED.value

                    # 发送订单确认
                    await self._send_order_update(client_oid, OrderState.SUBMITTED)

                    logger.info(
                        "Order submitted",
                        client_oid=client_oid,
                        broker_oid=broker_oid,
                        symbol=order_request['symbol']
                    )
                else:
                    await self._reject_order(order_request, "Failed to submit")
            else:
                # 模拟执行路径：立即生成成交
                order_record["broker_oid"] = order_record.get("broker_oid") or f"SIM-{uuid4()}"
                self.broker_oid_map[order_record["broker_oid"]] = client_oid
                order_record["status"] = OrderState.SUBMITTED.value
                await self._send_order_update(client_oid, OrderState.SUBMITTED)
                await self._simulate_execution(order_request)

        except Exception as e:
            logger.error("Failed to execute order",
                       client_oid=client_oid,
                       error=str(e))
            await self._reject_order(order_request, str(e))
    
    def _build_tiger_order(self, order_request: Dict):
        """构建 Tiger 订单对象"""
        from tigeropen.trade.domain.order import Order

        if not self.tiger_config:
            raise RuntimeError("Tiger client config not initialized")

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

        self.pending_orders.discard(client_oid)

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

    async def _simulate_execution(self, order_request: Dict):
        """模拟订单执行，直接生成成交记录"""
        client_oid = order_request["client_oid"]
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Order not found for simulation", client_oid=client_oid)
            return

        quantity = int(order_request.get("quantity", 0) or 0)
        if quantity <= 0:
            await self._reject_order(order_request, "Invalid quantity for simulation")
            return

        fallback_price = float(order_request.get("price") or 0.0)
        fill_price = await self._get_reference_price(order_request["symbol"], fallback=fallback_price)
        commission = float(order_request.get("commission") or 0.0)

        order["status"] = OrderState.FILLED.value
        order["fill_price"] = fill_price
        order["fill_quantity"] = quantity
        order["fill_time"] = datetime.utcnow().isoformat()

        await self._send_order_update(client_oid, OrderState.FILLED)
        await self._publish_fill(order, fill_price, quantity, commission)

        self.pending_orders.discard(client_oid)

        logger.info(
            "Simulated execution completed",
            client_oid=client_oid,
            symbol=order_request["symbol"],
            quantity=quantity,
            price=fill_price,
        )

    async def _get_reference_price(self, symbol: str, fallback: float = 0.0) -> float:
        """从 ClickHouse 查询最新价格，失败时回退到默认值"""
        candidate = fallback if fallback and fallback > 0 else 0.0

        if not self.ch_client:
            return candidate or float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))

        safe_symbol = symbol.replace("'", "")
        queries = [
            (
                "SELECT close FROM market.bars_1m_core "
                f"WHERE symbol = '{safe_symbol}' ORDER BY timestamp DESC LIMIT 1"
            ),
            (
                "SELECT close FROM trading.market_bars_1m_core "
                f"WHERE symbol = '{safe_symbol}' ORDER BY timestamp DESC LIMIT 1"
            ),
        ]

        def _run_queries() -> Optional[float]:
            for query in queries:
                try:
                    result = self.ch_client.execute(query)
                    if result:
                        price_val = float(result[0][0])
                        if price_val > 0:
                            return price_val
                except Exception as exc:  # pragma: no cover - 记录查询失败
                    logger.debug(
                        "Reference price query failed",
                        symbol=symbol,
                        query=query,
                        error=str(exc),
                    )
            return None

        price = await asyncio.to_thread(_run_queries)
        if price and price > 0:
            return price

        if candidate > 0:
            return candidate

        return float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))

    async def _publish_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """发布成交信息并更新模拟账户"""

        if fill_quantity <= 0:
            logger.debug(
                "Skip fill publish due to zero quantity",
                client_oid=order.get("client_oid"),
                symbol=order.get("symbol"),
            )
            return

        client_oid = order.get("client_oid")
        fill = {
            "fill_id": f"FILL_{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')}_{client_oid}",
            "client_oid": client_oid,
            "broker_oid": order.get("broker_oid"),
            "symbol": order.get("symbol"),
            "side": order.get("side"),
            "fill_price": float(fill_price),
            "fill_quantity": int(fill_quantity),
            "commission": float(commission),
            "fill_time": datetime.utcnow().isoformat(),
            "strategy": order.get("strategy"),
        }

        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='fills'
        )

        try:
            await self.producer.send_message(
                topic=topic,
                payload=fill,
                key=order.get('symbol'),
                source="tiger_adapter"
            )
            self.last_fill_event = datetime.now(timezone.utc)
            self.last_error = None
        except Exception as exc:
            self.last_error = str(exc)
            logger.error(
                "Failed to publish fill",
                client_oid=client_oid,
                symbol=order.get('symbol'),
                error=str(exc),
            )
            raise

        if not self.use_tiger_api:
            self._update_paper_account_from_fill(order, fill_price, fill_quantity, commission)

        logger.info(
            "Fill processed",
            client_oid=client_oid,
            symbol=order.get('symbol'),
            price=fill['fill_price'],
            quantity=fill['fill_quantity']
        )

    def _update_paper_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """根据模拟成交更新账户与持仓"""

        if self.account_info is None:
            self.account_info = dict(self._paper_account_template)

        account = self.account_info
        account["account_id"] = account.get("account_id") or self._paper_account_template["account_id"]

        side = (order.get("side") or "").lower()
        symbol = order.get("symbol")
        notional = fill_price * fill_quantity
        cash = float(account.get("cash", self.paper_initial_equity))

        if side == "buy":
            cash -= notional + commission
        else:
            cash += notional - commission

        account["cash"] = round(cash, 2)
        account["buying_power"] = round(max(cash, 0.0), 2)

        position = self.paper_positions.get(symbol, {"quantity": 0, "last_price": fill_price})
        direction = 1 if side == "buy" else -1
        position_qty = position.get("quantity", 0) + direction * fill_quantity

        if position_qty == 0:
            self.paper_positions.pop(symbol, None)
        else:
            position["quantity"] = position_qty
            position["last_price"] = fill_price
            self.paper_positions[symbol] = position

        total_value = cash
        for pos in self.paper_positions.values():
            total_value += abs(pos.get("quantity", 0)) * pos.get("last_price", fill_price)

        account["total_value"] = round(total_value, 2)
        account["update_time"] = datetime.utcnow().isoformat()

        logger.debug(
            "Paper account updated",
            symbol=symbol,
            cash=account["cash"],
            total_value=account["total_value"],
        )

    def _should_refresh_account(self, interval: int = 60) -> bool:
        """判断是否需要刷新实盘账户信息"""
        if not self.use_tiger_api:
            return False

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return False

        now = loop.time()
        return (now - self._last_account_refresh) >= interval
    
    async def _monitor_loop(self):
        """监控循环"""
        while self.running:
            try:
                await asyncio.sleep(5)  # 5秒检查一次

                # 更新订单状态
                if self.use_tiger_api:
                    await self._update_order_status()

                # 对账
                await self._reconcile_orders()

                # 更新账户信息
                if self._should_refresh_account():
                    await self._update_account_info()

                self.last_monitor_time = datetime.now(timezone.utc)

            except asyncio.CancelledError:
                break
            except Exception as e:
                self.last_error = str(e)
                logger.error("Monitor loop error", error=str(e))

    def _health_status(self) -> Dict[str, Any]:
        status = "healthy" if self.running else "starting"
        if self.use_tiger_api and not self.trade_client:
            status = "degraded"
        if self.last_error:
            status = "warning"

        details: Dict[str, Any] = {
            "service": "tiger_adapter",
            "running": self.running,
            "mode": "tiger_api" if self.use_tiger_api else "simulation",
            "pending_orders": len(self.pending_orders),
            "open_orders": len(self.orders),
            "last_order_event": self._format_dt(self.last_order_event),
            "last_fill_event": self._format_dt(self.last_fill_event),
            "last_monitor": self._format_dt(self.last_monitor_time),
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
    
    async def _update_order_status(self):
        """更新订单状态"""
        if not self.use_tiger_api:
            return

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
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Fill received for unknown order", client_oid=client_oid)
            return

        fill_price = float(getattr(tiger_order, "avg_fill_price", 0) or 0)
        fill_quantity = int(getattr(tiger_order, "filled_quantity", 0) or 0)
        commission = float(getattr(tiger_order, "commission", 0) or 0)

        await self._publish_fill(order, fill_price, fill_quantity, commission)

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

        if not self.use_tiger_api:
            order["status"] = OrderState.CANCELLED.value
            await self._send_order_update(client_oid, OrderState.CANCELLED)
            self.pending_orders.discard(client_oid)
            logger.info("Order cancelled (simulation)", client_oid=client_oid)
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

    parser = argparse.ArgumentParser(description="Tiger adapter service")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8005,
        help="HTTP port for health checks (default: 8005)",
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

    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "tiger_adapter"

    adapter: Optional[TigerAdapter] = None

    try:
        adapter = TigerAdapter(config, port=args.port)
        await adapter.start()

        logger.info(
            "Tiger adapter running",
            env=args.env,
            port=args.port,
            health_endpoint=f"http://localhost:{args.port}/health",
        )

        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down Tiger adapter...")
    except Exception as exc:
        if adapter:
            adapter.last_error = str(exc)
        logger.error("Tiger adapter error", error=str(exc), exc_info=True)
    finally:
        if adapter:
            await adapter.stop()


if __name__ == "__main__":
    asyncio.run(main())