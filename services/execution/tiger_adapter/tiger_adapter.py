"""Tiger 券商执行适配器 - 基于通用适配器基类"""

import argparse
import asyncio
import os
import sys
from datetime import datetime
from typing import Dict, Optional

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

import structlog
from tigeropen.common.consts import Market, OrderStatus, OrderType
from tigeropen.trade.trade_client import TradeClient
from tigeropen.trade.request.model import OrdersParams

from configs.base import TradingConfig
from configs.tiger_config import create_tiger_client_config
from infrastructure.clickhouse.client import create_client
from services.execution.base_adapter import BaseExecutionAdapter, OrderState
from monitoring import Observability, SLOConfig, setup_observability

logger = structlog.get_logger()


class TigerAdapter(BaseExecutionAdapter):
    """
    Tiger 券商执行适配器
    
    功能：
    1. 继承基类的所有通用逻辑
    2. 实现 Tiger 特定的券商对接
    3. 支持实盘/模拟双模式
    4. 完整的订单生命周期管理
    """
    
    def __init__(
        self,
        config: TradingConfig,
        port: int = 8005,
        *,
        observability: Optional[Observability] = None,
    ):
        super().__init__(config, "tiger", port, observability=observability)
        
        # Tiger API 模式判断
        use_api_override = os.getenv("TRADING_USE_TIGER_API")
        if use_api_override is not None:
            self.use_tiger_api = use_api_override.lower() in {"1", "true", "yes"}
        else:
            self.use_tiger_api = config.env.env.lower() == "live"
        
        # Tiger API 客户端（仅实盘模式）
        self.tiger_config = None
        self.trade_client: Optional[TradeClient] = None
        if self.use_tiger_api:
            self.tiger_config = create_tiger_client_config(config.env)
            self.trade_client = TradeClient(self.tiger_config)
        
        # ClickHouse 客户端（用于价格查询）
        self.ch_client = None
        try:
            self.ch_client = create_client(
                host=config.env.clickhouse_host,
                port=config.env.clickhouse_http_port,
                database=config.env.clickhouse_database,
                username=config.env.clickhouse_user,
                password=config.env.clickhouse_password,
            )
        except Exception as exc:
            logger.warning("Failed to initialize ClickHouse client", error=str(exc))
            self.ch_client = None
        
        # 模拟账户配置（非实盘模式使用）
        try:
            self.paper_initial_equity = float(os.getenv("TRADING_PAPER_EQUITY", "1000000"))
        except ValueError:
            self.paper_initial_equity = 1_000_000.0
        
        # Tiger 特定状态管理
        self.processed_fill_quantities: Dict[str, int] = {}  # 追踪已处理的成交数量
        self.paper_positions: Dict[str, Dict[str, float]] = {}  # 模拟持仓
        
        logger.info(
            "Tiger adapter initialized",
            env=config.env.env,
            use_tiger_api=self.use_tiger_api,
            paper_equity=self.paper_initial_equity if not self.use_tiger_api else None,
        )
    
    # ===== 实现基类的抽象方法 =====
    
    async def _initialize_broker_resources(self):
        """初始化 Tiger 券商资源"""
        if self.use_tiger_api:
            # 实盘模式：验证 Tiger API 连接
            try:
                # 简单的连接测试
                if self.trade_client:
                    # 可以添加一个简单的API调用来验证连接
                    logger.info("Tiger API client initialized successfully")
            except Exception as exc:
                logger.error("Failed to initialize Tiger API", error=str(exc))
                raise
        else:
            # 模拟模式：初始化模拟账户
            account_id = os.getenv("TRADING_PAPER_ACCOUNT_ID", self.account_id)
            user_id = os.getenv("TRADING_USER_ID", self.user_id)
            self.account_id = account_id
            self.user_id = user_id

            self.account_info = {
                "account_id": account_id,
                "user_id": user_id,
                "cash": self.paper_initial_equity,
                "buying_power": self.paper_initial_equity,
                "total_value": self.paper_initial_equity,
                "update_time": datetime.utcnow().isoformat(),
            }
            
        logger.info("Tiger broker resources initialized", 
                   mode="live" if self.use_tiger_api else "simulation")
    
    async def _cleanup_broker_resources(self):
        """清理 Tiger 券商资源"""
        if self.ch_client:
            try:
                self.ch_client.disconnect()
            except Exception as exc:
                logger.warning("Failed to disconnect ClickHouse client", error=str(exc))
        
        self.processed_fill_quantities.clear()
        self.paper_positions.clear()
        
        logger.info("Tiger broker resources cleaned up")
    
    async def _submit_order_to_broker(self, order_request: Dict) -> Optional[str]:
        """提交订单到 Tiger 券商"""
        if self.use_tiger_api:
            return await self._submit_order_to_tiger_api(order_request)
        else:
            return await self._submit_order_simulation(order_request)
    
    async def _cancel_order_at_broker(self, broker_oid: str) -> bool:
        """在 Tiger 券商取消订单"""
        if self.use_tiger_api:
            return await self._cancel_order_at_tiger_api(broker_oid)
        else:
            return await self._cancel_order_simulation(broker_oid)
    
    async def _update_order_status_from_broker(self):
        """从 Tiger 券商更新订单状态"""
        if self.use_tiger_api:
            await self._update_orders_from_tiger_api()
        else:
            # 模拟模式使用基类的模拟执行，无需额外状态更新
            pass
    
    async def _update_account_info_from_broker(self):
        """从 Tiger 券商更新账户信息"""
        if self.use_tiger_api:
            await self._update_account_from_tiger_api()
        else:
            await self._update_paper_account()
    
    def _validate_order_for_broker(self, order: Dict) -> bool:
        """Tiger 特定的订单验证"""
        # 基本字段检查
        if not order.get('symbol'):
            return False
        
        if not order.get('side') in ['buy', 'sell']:
            return False
        
        quantity = order.get('quantity', 0)
        if not isinstance(quantity, (int, float)) or quantity <= 0:
            return False
        
        # Tiger 特定验证
        if self.use_tiger_api and self.config.env.env == "live":
            # 实盘环境额外检查
            strategy = order.get('strategy')
            if strategy not in (self.config.risk.strategy_whitelist or []):
                logger.warning("Order strategy not in whitelist", 
                             strategy=strategy,
                             whitelist=self.config.risk.strategy_whitelist)
                return False
        
        return True
    
    # ===== Tiger API 实盘方法 =====
    
    async def _submit_order_to_tiger_api(self, order_request: Dict) -> Optional[str]:
        """提交订单到 Tiger API"""
        try:
            tiger_order = self._build_tiger_order(order_request)
            
            # 提交订单
            result = self.trade_client.place_order(tiger_order)
            
            if result and hasattr(result, 'id'):
                broker_oid = str(result.id)
                logger.info("Order submitted to Tiger API", 
                           client_oid=order_request.get("client_oid"),
                           broker_oid=broker_oid,
                           symbol=order_request.get("symbol"))
                return broker_oid
            else:
                logger.error("Failed to submit order to Tiger API", 
                           result=str(result))
                return None
                
        except Exception as exc:
            logger.error("Error submitting order to Tiger API", 
                        error=str(exc),
                        client_oid=order_request.get("client_oid"))
            return None
    
    async def _cancel_order_at_tiger_api(self, broker_oid: str) -> bool:
        """在 Tiger API 取消订单"""
        try:
            result = self.trade_client.cancel_order(id=int(broker_oid))
            success = result is not None
            
            logger.info("Order cancellation request sent to Tiger API", 
                       broker_oid=broker_oid,
                       success=success)
            return success
            
        except Exception as exc:
            logger.error("Error cancelling order at Tiger API", 
                        error=str(exc),
                        broker_oid=broker_oid)
            return False
    
    async def _update_orders_from_tiger_api(self):
        """从 Tiger API 更新订单状态"""
        if not self.pending_orders:
            return
        
        try:
            # 查询待处理订单的状态
            for client_oid in list(self.pending_orders):
                order = self.orders.get(client_oid)
                if not order or not order.get("broker_oid"):
                    continue
                
                broker_oid = order["broker_oid"]
                
                # 查询 Tiger 订单状态
                tiger_order = self.trade_client.get_order(id=int(broker_oid))
                if not tiger_order:
                    continue
                
                # 更新状态
                old_status = order.get("status")
                new_status = self._map_tiger_order_status(tiger_order.status)
                
                if old_status != new_status.value:
                    order["status"] = new_status.value
                    await self._send_order_update(client_oid, new_status)
                    
                    # 处理成交
                    if new_status in [OrderState.PARTIAL, OrderState.FILLED]:
                        await self._handle_tiger_fill(client_oid, tiger_order)
                        
                        if new_status == OrderState.FILLED:
                            self.pending_orders.discard(client_oid)
                            self.processed_fill_quantities.pop(client_oid, None)
                    elif new_status in [OrderState.CANCELLED, OrderState.REJECTED]:
                        self.pending_orders.discard(client_oid)
                        self.processed_fill_quantities.pop(client_oid, None)
                        
        except Exception as exc:
            logger.error("Error updating orders from Tiger API", error=str(exc))
    
    async def _update_account_from_tiger_api(self):
        """从 Tiger API 更新账户信息"""
        try:
            # 查询账户信息
            account = self.trade_client.get_account()
            if account:
                account_id = getattr(account, 'account', 'unknown')
                if account_id:
                    self.account_id = account_id
                user_id = getattr(account, 'user_id', None) or os.getenv("TRADING_USER_ID", self.user_id)
                if user_id:
                    self.user_id = str(user_id)
                self.account_info = {
                    "account_id": self.account_id,
                    "user_id": self.user_id,
                    "cash": float(getattr(account, 'cash', 0)),
                    "buying_power": float(getattr(account, 'buying_power', 0)),
                    "total_value": float(getattr(account, 'net_liquidation', 0)),
                    "update_time": datetime.utcnow().isoformat(),
                }
                
        except Exception as exc:
            logger.error("Error updating account from Tiger API", error=str(exc))
    
    # ===== Tiger 模拟模式方法 =====
    
    async def _submit_order_simulation(self, order_request: Dict) -> Optional[str]:
        """提交订单到模拟模式"""
        from uuid import uuid4
        broker_oid = f"TIGER_SIM_{uuid4().hex[:8].upper()}"
        
        # 模拟提交延迟
        await asyncio.sleep(0.02)
        
        # 异步模拟执行（使用基类方法）
        asyncio.create_task(
            self._simulate_order_execution(order_request, broker_oid, delay_seconds=0.1)
        )
        
        logger.debug("Order submitted to Tiger simulation", 
                    client_oid=order_request.get("client_oid"),
                    broker_oid=broker_oid,
                    symbol=order_request.get("symbol"))
        
        return broker_oid
    
    async def _cancel_order_simulation(self, broker_oid: str) -> bool:
        """在模拟模式取消订单"""
        await asyncio.sleep(0.01)
        logger.debug("Order cancelled in Tiger simulation", broker_oid=broker_oid)
        return True
    
    async def _update_paper_account(self):
        """更新模拟账户信息"""
        if self.account_info:
            self.account_info["update_time"] = datetime.utcnow().isoformat()
            
            # 重新计算总价值
            total_value = float(self.account_info.get("cash", 0))
            for position in self.paper_positions.values():
                qty = position.get("quantity", 0)
                price = position.get("last_price", 100.0)
                total_value += abs(qty) * price
            
            self.account_info["total_value"] = round(total_value, 2)
    
    # ===== Tiger 特定辅助方法 =====
    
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
        order_type = order_request.get('order_type', 'market').lower()
        if order_type == 'market':
            order.order_type = OrderType.MKT
        elif order_type == 'limit':
            order.order_type = OrderType.LMT
            order.limit_price = order_request.get('price', 0)
        
        order.client_oid = order_request['client_oid']
        return order
    
    def _map_tiger_order_status(self, tiger_status: str) -> OrderState:
        """映射 Tiger 订单状态到标准状态"""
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
    
    async def _handle_tiger_fill(self, client_oid: str, tiger_order):
        """处理 Tiger 成交"""
        avg_fill_price = getattr(tiger_order, "avg_fill_price", None)
        fill_price = float(avg_fill_price) if avg_fill_price is not None and avg_fill_price > 0 else 0.0
        total_filled_quantity = int(getattr(tiger_order, "filled_quantity", 0) or 0)
        commission = float(getattr(tiger_order, "commission", 0) or 0)

        # 验证价格有效性
        if fill_price <= 0:
            logger.warning("Tiger fill with invalid price, skipping", 
                         client_oid=client_oid,
                         avg_fill_price=avg_fill_price,
                         fill_price=fill_price)
            return

        # 计算增量成交数量，避免重复处理
        previously_processed = self.processed_fill_quantities.get(client_oid, 0)
        incremental_quantity = total_filled_quantity - previously_processed
        
        if incremental_quantity <= 0:
            logger.debug("No new fills to process", 
                        client_oid=client_oid,
                        total_filled=total_filled_quantity,
                        previously_processed=previously_processed)
            return
        
        # 更新已处理数量
        self.processed_fill_quantities[client_oid] = total_filled_quantity

        # 使用基类的通用成交处理逻辑
        await self._handle_fill_from_broker(client_oid, fill_price, incremental_quantity, commission)
        
        logger.info("Processed incremental Tiger fill",
                   client_oid=client_oid,
                   incremental_quantity=incremental_quantity,
                   total_filled=total_filled_quantity,
                   price=fill_price)
    
    async def _get_reference_price(self, symbol: str) -> Optional[float]:
        """从 ClickHouse 获取参考价格"""
        if not self.ch_client:
            return None
        
        try:
            result = self.ch_client.execute(
                """
                SELECT close_price 
                FROM trading.market_bars_1m_core 
                WHERE symbol = %(symbol)s AND env = %(env)s
                ORDER BY bar_time DESC 
                LIMIT 1
                """,
                {"symbol": symbol, "env": self.config.env.env}
            )
            
            if result and len(result) > 0:
                return float(result[0][0])
        except Exception as exc:
            logger.debug("Failed to get reference price from ClickHouse", 
                        symbol=symbol, error=str(exc))
        
        return None
    
    # ===== 重写基类方法 =====
    
    async def _get_simulation_price(self, order_request: Dict) -> float:
        """获取模拟价格（重写基类方法，使用 ClickHouse 价格）"""
        symbol = order_request.get("symbol")
        
        # 1. 尝试从订单中获取价格
        order_price = order_request.get("price")
        if order_price and float(order_price) > 0:
            return float(order_price)
        
        # 2. 尝试从 ClickHouse 获取参考价格
        if symbol:
            ref_price = await self._get_reference_price(symbol)
            if ref_price and ref_price > 0:
                return ref_price
        
        # 3. 使用环境变量默认价格
        return float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))
    
    async def _update_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0
    ) -> None:
        """根据成交更新账户（重写基类方法）"""
        if self.use_tiger_api:
            # 实盘模式：账户信息由 Tiger API 提供，无需手动更新
            return
        else:
            # 模拟模式：更新模拟账户
            await self._update_paper_account_from_fill(order, fill_price, fill_quantity, commission)
    
    async def _update_paper_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """更新模拟账户"""
        if not self.account_info:
            await self._initialize_broker_resources()

        account = self.account_info
        side = (order.get("side") or "").lower()
        symbol = order.get("symbol")
        notional = fill_price * fill_quantity
        cash = float(account.get("cash", self.paper_initial_equity))

        # 更新现金
        if side == "buy":
            cash -= notional + commission
        else:  # sell
            cash += notional - commission

        account["cash"] = round(cash, 2)
        account["buying_power"] = round(max(cash, 0.0), 2)

        # 更新持仓
        position = self.paper_positions.get(symbol, {"quantity": 0, "last_price": fill_price})
        direction = 1 if side == "buy" else -1
        new_quantity = position.get("quantity", 0) + direction * fill_quantity

        if new_quantity == 0:
            self.paper_positions.pop(symbol, None)
        else:
            position["quantity"] = new_quantity
            position["last_price"] = fill_price
            self.paper_positions[symbol] = position

        # 更新总价值
        total_value = cash
        for pos in self.paper_positions.values():
            total_value += abs(pos.get("quantity", 0)) * pos.get("last_price", fill_price)

        account["total_value"] = round(total_value, 2)
        account["update_time"] = datetime.utcnow().isoformat()

        logger.debug("Tiger paper account updated", 
                    symbol=symbol, 
                    cash=account["cash"],
                    total_value=account["total_value"])


async def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Tiger execution adapter service")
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
    parser.add_argument(
        "--metrics-port",
        type=int,
        default=None,
        help="Prometheus metrics port (default: http port + 1000)",
    )

    args = parser.parse_args()

    log_level = "DEBUG" if args.verbose else "INFO"

    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "tiger_adapter"
    config.service.log_level = log_level

    metrics_port = args.metrics_port or (args.port + 1000)
    observability = setup_observability(
        service_name=config.service.name,
        environment=config.env.env,
        log_level=log_level,
        metrics_port=metrics_port,
        slo_config=SLOConfig(
            max_end_to_end_latency_seconds=1.5,
            max_consumer_lag_records=5,
        ),
    )

    adapter: Optional[TigerAdapter] = None

    try:
        adapter = TigerAdapter(config, port=args.port, observability=observability)
        await adapter.start()

        logger.info(
            "Tiger adapter running",
            env=args.env,
            port=args.port,
            health_endpoint=f"http://localhost:{args.port}/health",
        )
        if observability.metrics_endpoint:
            logger.info("Prometheus metrics", endpoint=observability.metrics_endpoint)
        if observability.log_path:
            logger.info("Structured log file", path=str(observability.log_path))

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
