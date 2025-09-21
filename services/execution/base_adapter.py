"""
交易执行适配器基类 - 支持多券商扩展

设计原则：
1. 统一的订单接口和生命周期管理
2. 标准化的 Kill-Switch 管理命令支持  
3. 券商无关的错误处理和重试机制
4. 可扩展的账户信息和持仓管理
"""

import asyncio
import os
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional, Set

import structlog

from configs.base import TradingConfig, MessageEnvelope
from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from services.common import ServiceHealthServer
from monitoring import Observability

logger = structlog.get_logger()


class OrderState(Enum):
    """统一订单状态"""
    PENDING = "pending"
    SUBMITTED = "submitted"
    PARTIAL = "partial"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


class BaseExecutionAdapter(ABC):
    """
    交易执行适配器基类
    
    所有券商适配器都应继承此类并实现抽象方法
    """
    
    def __init__(
        self,
        config: TradingConfig,
        adapter_name: str,
        port: int,
        *,
        observability: Optional[Observability] = None,
    ):
        self.config = config
        self.adapter_name = adapter_name
        self.port = port

        self.observability = observability

        # Kafka 客户端
        self.producer = AsyncProducer(config, observability=observability)
        self.order_consumer: Optional[AsyncConsumer] = None
        self.admin_consumer: Optional[AsyncConsumer] = None
        
        # 订单管理
        self.orders: Dict[str, Dict] = {}  # client_oid -> order
        self.broker_oid_map: Dict[str, str] = {}  # broker_oid -> client_oid
        self.pending_orders: Set[str] = set()

        # 账户信息
        self.account_info: Optional[Dict] = None
        self.account_id: str = os.getenv("TRADING_ACCOUNT_ID") or config.env.default_account_id
        self.user_id: str = os.getenv("TRADING_USER_ID") or config.env.default_user_id

        # 运行状态
        self.running = False
        self._monitor_task: Optional[asyncio.Task] = None
        self.start_time = datetime.now(timezone.utc)
        self.last_error: Optional[str] = None
        self.last_order_event: Optional[datetime] = None
        self.last_fill_event: Optional[datetime] = None
        self.last_monitor_time: Optional[datetime] = None
        
        # Kill-Switch 状态
        self.trading_disabled = False
        
        self.health_server = ServiceHealthServer(self.port, self._health_status)
        
        logger.info(
            f"{self.adapter_name} adapter initialized",
            env=config.env.env,
            port=port
        )

    def _resolve_account_id(self) -> str:
        """Return the active trading account identifier."""

        account_id = self.account_id
        if isinstance(self.account_info, dict):
            candidate = self.account_info.get("account_id")
            if candidate:
                account_id = str(candidate)
        self.account_id = account_id
        return account_id

    def _resolve_user_id(self) -> str:
        """Return the owner/user identifier associated with the account."""

        user_id = self.user_id
        if isinstance(self.account_info, dict):
            candidate = self.account_info.get("user_id")
            if candidate:
                user_id = str(candidate)
        self.user_id = user_id
        return user_id

    async def start(self):
        """启动适配器"""
        self.last_error = None
        await self.producer.start()
        
        # 初始化券商特定资源
        await self._initialize_broker_resources()
        
        # 启动消费者
        await self._start_order_consumer()
        await self._start_admin_consumer()
        
        # 启动监控任务
        self.running = True
        self.start_time = datetime.now(timezone.utc)
        self._monitor_task = asyncio.create_task(self._monitor_loop())
        
        await self.health_server.start()
        
        logger.info(f"{self.adapter_name} adapter started", port=self.port)
    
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
        
        if self.admin_consumer:
            await self.admin_consumer.stop()
        
        await self.producer.stop()
        await self.health_server.stop()
        
        # 清理券商特定资源
        await self._cleanup_broker_resources()
        
        logger.info(f"{self.adapter_name} adapter stopped")
    
    # ===== 抽象方法：需要各券商实现 =====
    
    @abstractmethod
    async def _initialize_broker_resources(self):
        """初始化券商特定资源（API客户端、配置等）"""
        pass
    
    @abstractmethod
    async def _cleanup_broker_resources(self):
        """清理券商特定资源"""
        pass
    
    @abstractmethod
    async def _submit_order_to_broker(self, order_request: Dict) -> Optional[str]:
        """
        向券商提交订单
        
        Args:
            order_request: 标准化订单请求
            
        Returns:
            broker_oid: 券商返回的订单ID，失败返回None
        """
        pass
    
    @abstractmethod
    async def _cancel_order_at_broker(self, broker_oid: str) -> bool:
        """
        在券商端取消订单
        
        Args:
            broker_oid: 券商订单ID
            
        Returns:
            bool: 取消是否成功
        """
        pass
    
    @abstractmethod
    async def _update_order_status_from_broker(self):
        """从券商端更新订单状态"""
        pass
    
    @abstractmethod
    async def _update_account_info_from_broker(self):
        """从券商端更新账户信息"""
        pass
    
    @abstractmethod
    def _validate_order_for_broker(self, order: Dict) -> bool:
        """
        券商特定的订单验证
        
        Args:
            order: 订单信息
            
        Returns:
            bool: 验证是否通过
        """
        pass
    
    # ===== 通用成交处理逻辑 =====
    
    async def _publish_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """发布成交信息（通用逻辑）"""
        if fill_quantity <= 0:
            logger.debug("Skip fill publish due to zero quantity", client_oid=order.get("client_oid"))
            return
        
        if fill_price <= 0:
            logger.debug("Skip fill publish due to zero price", 
                        client_oid=order.get("client_oid"), 
                        price=fill_price)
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
            "adapter": self.adapter_name,
        }

        fill["account_id"] = order.get("account_id") or self._resolve_account_id()
        fill["user_id"] = order.get("user_id") or self._resolve_user_id()

        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='fills'
        )

        try:
            await self.producer.send_message(
                topic=topic,
                payload=fill,
                key=order.get('symbol'),
                source=f"{self.adapter_name}_adapter",
                trace_id=order.get('trace_id')  # 从订单中获取 trace_id
            )
            self.last_fill_event = datetime.now(timezone.utc)
            self.last_error = None
        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to publish fill", client_oid=client_oid, error=str(exc))
            raise

        logger.info("Fill processed", 
                   client_oid=client_oid, 
                   symbol=order.get('symbol'),
                   adapter=self.adapter_name)
    
    async def _handle_fill_from_broker(
        self,
        client_oid: str,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0
    ) -> None:
        """处理来自券商的成交（通用逻辑）"""
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Fill received for unknown order", 
                         client_oid=client_oid,
                         adapter=self.adapter_name)
            return

        # 更新订单状态
        order["status"] = OrderState.FILLED.value
        order["fill_price"] = fill_price
        order["fill_quantity"] = fill_quantity
        order["fill_time"] = datetime.utcnow().isoformat()

        # 发送订单状态更新
        await self._send_order_update(client_oid, OrderState.FILLED)
        
        # 发布成交信息
        await self._publish_fill(order, fill_price, fill_quantity, commission)

        # 更新账户信息（如果是模拟模式）
        await self._update_account_from_fill(order, fill_price, fill_quantity, commission)

        # 从待处理订单中移除
        self.pending_orders.discard(client_oid)

        logger.info("Fill handled",
                   client_oid=client_oid,
                   symbol=order.get("symbol"),
                   quantity=fill_quantity,
                   price=fill_price,
                   adapter=self.adapter_name)
    
    async def _simulate_order_execution(
        self,
        order_request: Dict,
        broker_oid: str,
        delay_seconds: float = 0.1
    ) -> None:
        """模拟订单执行（通用逻辑）"""
        client_oid = order_request["client_oid"]
        
        # 模拟执行延迟
        await asyncio.sleep(delay_seconds)
        
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Order not found for simulation", 
                         client_oid=client_oid,
                         adapter=self.adapter_name)
            return

        quantity = int(order_request.get("quantity", 0) or 0)
        if quantity <= 0:
            logger.warning("Invalid quantity for simulation", 
                         client_oid=client_oid,
                         adapter=self.adapter_name)
            return

        # 获取模拟价格
        fill_price = await self._get_simulation_price(order_request)
        commission = float(order_request.get("commission") or 0.0)

        # 处理成交
        await self._handle_fill_from_broker(client_oid, fill_price, quantity, commission)

        logger.info("Simulated execution completed",
                   client_oid=client_oid,
                   symbol=order_request["symbol"],
                   quantity=quantity,
                   price=fill_price,
                   adapter=self.adapter_name)
    
    async def _get_simulation_price(self, order_request: Dict) -> float:
        """获取模拟价格（可被子类重写）"""
        # 默认使用订单价格或环境变量中的默认价格
        fallback_price = float(order_request.get("price") or 0.0)
        if fallback_price > 0:
            return fallback_price
        
        return float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))
    
    async def _update_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0
    ) -> None:
        """根据成交更新账户信息（可被子类重写）"""
        # 基类默认不做任何处理，由子类实现具体逻辑
        pass
    
    # ===== 通用业务逻辑 =====
    
    async def _start_order_consumer(self):
        """启动订单消费者"""
        order_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='orders'
        )
        
        self.order_consumer = AsyncConsumer(
            self.config,
            [order_topic],
            f"{self.adapter_name}_adapter",
            self._handle_order,
            observability=self.observability,
        )
        
        await self.order_consumer.start()
    
    async def _start_admin_consumer(self):
        """启动管理员消费者"""
        admin_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="admin",
        )
        self.admin_consumer = AsyncConsumer(
            self.config,
            [admin_topic],
            f"{self.adapter_name}_adapter_admin",
            self._handle_admin,
            observability=self.observability,
        )
        await self.admin_consumer.start()
    
    async def _handle_order(self, envelope: MessageEnvelope):
        """处理订单请求"""
        try:
            order_request = envelope.payload
            client_oid = order_request['client_oid']
            self.last_order_event = datetime.now(timezone.utc)
            self.last_error = None

            account_id = order_request.get("account_id") or self._resolve_account_id()
            user_id = order_request.get("user_id") or self._resolve_user_id()
            order_request["account_id"] = account_id
            order_request["user_id"] = user_id

            # 添加 trace_id 到订单请求中
            order_request['trace_id'] = envelope.trace_id

            # 检查交易是否被禁用
            if self.trading_disabled:
                await self._reject_order(order_request, "Trading disabled by admin")
                return

            # 检查幂等性
            if client_oid in self.orders:
                logger.warning("Duplicate order", client_oid=client_oid)
                return
            
            # 券商特定验证
            if not self._validate_order_for_broker(order_request):
                await self._reject_order(order_request, "Broker validation failed")
                return

            # 执行订单
            await self._execute_order(order_request)

        except Exception as e:
            self.last_error = str(e)
            logger.error("Failed to handle order", error=str(e))
    
    async def _handle_admin(self, envelope: MessageEnvelope):
        """处理管理员命令"""
        try:
            payload = envelope.payload or {}
            action = (payload.get("action") or "").lower()
            actor = payload.get("triggered_by") or payload.get("actor") or "unknown"
            reason = payload.get("reason") or "Manual trigger"

            logger.info("Admin action received", 
                       adapter=self.adapter_name,
                       action=action, 
                       actor=actor, 
                       reason=reason)

            # live 环境白名单校验
            if self.config.env.env == "live":
                whitelist_env = os.getenv("TRADING_LIVE_ADMIN_WHITELIST", "")
                whitelist = {x.strip() for x in whitelist_env.split(",") if x.strip()}
                if whitelist and actor not in whitelist:
                    logger.warning(
                        "Admin action rejected (not in whitelist)",
                        adapter=self.adapter_name,
                        action=action,
                        actor=actor,
                        whitelist=list(whitelist)
                    )
                    return

            # 执行管理员命令
            if action == "disable_trading":
                await self._admin_disable_trading(actor, reason)
            elif action == "cancel_all_orders" or action == "emergency":
                await self._admin_cancel_all_orders(actor, reason)
            else:
                logger.debug("Admin action not handled by adapter", 
                           adapter=self.adapter_name,
                           action=action)

        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to handle admin command", 
                        adapter=self.adapter_name,
                        error=str(exc))
    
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
            order_record["account_id"] = order_request.get("account_id") or self._resolve_account_id()
            order_record["user_id"] = order_request.get("user_id") or self._resolve_user_id()
            self.orders[client_oid] = order_record
            self.pending_orders.add(client_oid)

            # 提交到券商
            broker_oid = await self._submit_order_to_broker(order_request)
            
            if broker_oid:
                self.broker_oid_map[broker_oid] = client_oid
                order_record["broker_oid"] = broker_oid
                order_record["status"] = OrderState.SUBMITTED.value
                
                # 发送订单确认
                await self._send_order_update(client_oid, OrderState.SUBMITTED)
                
                logger.info(
                    "Order submitted",
                    adapter=self.adapter_name,
                    client_oid=client_oid,
                    broker_oid=broker_oid,
                    symbol=order_request['symbol']
                )
            else:
                await self._reject_order(order_request, "Failed to submit to broker")

        except Exception as e:
            logger.error("Failed to execute order",
                        adapter=self.adapter_name,
                        client_oid=client_oid,
                        error=str(e))
            await self._reject_order(order_request, str(e))
    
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
                      adapter=self.adapter_name,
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
            "price": order.get('price', 0.0),  # 包含原始订单价格
            "order_type": order.get('order_type', 'market'),  # 包含订单类型
            "strategy": order.get('strategy', 'unknown'),  # 包含策略信息
            "update_time": datetime.utcnow().isoformat(),
            "adapter": self.adapter_name
        }

        update["account_id"] = order.get("account_id") or self._resolve_account_id()
        update["user_id"] = order.get("user_id") or self._resolve_user_id()

        # 订单状态更新统一发送到 orders topic
        # 成交信息由 _publish_fill 专门负责发送到 fills topic
        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='orders'
        )
        
        await self.producer.send_message(
            topic=topic,
            payload=update,
            key=order['symbol'],
            source=f"{self.adapter_name}_adapter",
            trace_id=order.get('trace_id')
        )
    
    async def _admin_disable_trading(self, actor: str, reason: str):
        """禁用交易"""
        self.trading_disabled = True
        logger.warning(
            "🚨 TRADING DISABLED by admin",
            adapter=self.adapter_name,
            actor=actor,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat()
        )
    
    async def _admin_cancel_all_orders(self, actor: str, reason: str):
        """取消所有订单"""
        orders_to_cancel = list(self.pending_orders)
        
        if not orders_to_cancel:
            logger.info("No orders to cancel", 
                       adapter=self.adapter_name,
                       actor=actor)
            return
        
        logger.warning(
            "🚨 CANCELLING ALL ORDERS by admin",
            adapter=self.adapter_name,
            actor=actor,
            reason=reason,
            orders_count=len(orders_to_cancel),
            timestamp=datetime.now(timezone.utc).isoformat()
        )
        
        for client_oid in orders_to_cancel:
            try:
                await self._cancel_order(client_oid)
            except Exception as exc:
                logger.error(
                    "Failed to cancel order",
                    adapter=self.adapter_name,
                    client_oid=client_oid,
                    error=str(exc),
                    actor=actor
                )
    
    async def _cancel_order(self, client_oid: str):
        """取消订单"""
        order = self.orders.get(client_oid)
        if not order:
            return

        broker_oid = order.get("broker_oid")
        if not broker_oid:
            return

        # 调用券商特定的取消逻辑
        success = await self._cancel_order_at_broker(broker_oid)
        
        if success:
            order["status"] = OrderState.CANCELLED.value
            await self._send_order_update(client_oid, OrderState.CANCELLED)
            self.pending_orders.discard(client_oid)
            
            logger.info("Order cancelled", 
                       adapter=self.adapter_name,
                       client_oid=client_oid)
    
    async def _monitor_loop(self):
        """监控循环"""
        while self.running:
            try:
                await asyncio.sleep(5)  # 5秒检查一次

                # 更新订单状态
                await self._update_order_status_from_broker()

                # 更新账户信息
                await self._update_account_info_from_broker()

                # 对账检查
                await self._reconcile_orders()

                self.last_monitor_time = datetime.now(timezone.utc)

            except asyncio.CancelledError:
                break
            except Exception as e:
                self.last_error = str(e)
                logger.error("Monitor loop error", 
                           adapter=self.adapter_name,
                           error=str(e))

    async def _reconcile_orders(self):
        """订单对账"""
        now = datetime.utcnow()
        
        for client_oid in list(self.pending_orders):
            order = self.orders.get(client_oid)
            if not order:
                continue
            
            submit_time = datetime.fromisoformat(order.get('submit_time', now.isoformat()))
            
            # 超过10分钟未成交
            if (now - submit_time).total_seconds() > 600:
                logger.warning("Order timeout, cancelling",
                             adapter=self.adapter_name,
                             client_oid=client_oid)
                await self._cancel_order(client_oid)
    
    def _health_status(self) -> Dict[str, Any]:
        """健康状态检查"""
        status = "healthy" if self.running else "starting"
        if self.last_error:
            status = "warning"

        details: Dict[str, Any] = {
            "service": f"{self.adapter_name}_adapter",
            "running": self.running,
            "trading_disabled": self.trading_disabled,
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
