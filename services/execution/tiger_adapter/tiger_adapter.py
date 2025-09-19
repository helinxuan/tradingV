"""Tiger 券商执行适配器 - 基于通用适配器接口"""

import argparse
import asyncio
import os
from datetime import datetime, timezone
from typing import Dict, Optional
from uuid import uuid4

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
    1. 继承通用执行接口，实现 Tiger 特定逻辑
    2. 支持实盘/模拟双模式
    3. 完整的订单生命周期管理
    4. Kill-Switch 管理命令支持
    """
    
    def __init__(
        self,
        config: TradingConfig,
        port: int = 8005,
        *,
        observability: Optional[Observability] = None,
    ):
        super().__init__(config, "tiger", port, observability=observability)
        self.observability = observability
        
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
        
        # 模拟账户配置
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
        
        # Tiger 特定状态
        self._last_account_refresh: float = 0.0
        
        logger.info(
            "Tiger adapter initialized",
            env=config.env.env,
            mode="tiger_api" if self.use_tiger_api else "simulation",
            config_path=config.env.tiger_config_props_path if self.use_tiger_api else None,
        )
    
    # ===== 实现抽象方法 =====
    
    async def _initialize_broker_resources(self):
        """初始化 Tiger 特定资源"""
        if self.use_tiger_api:
            await self._update_account_info_from_broker()
        else:
            self.account_info = dict(self._paper_account_template)
    
    async def _cleanup_broker_resources(self):
        """清理 Tiger 特定资源"""
        if self.ch_client:
            self.ch_client.disconnect()
    
    async def _submit_order_to_broker(self, order_request: Dict) -> Optional[str]:
        """向 Tiger 提交订单"""
        if self.use_tiger_api:
            if not self.trade_client:
                raise RuntimeError("Tiger trade client not available")

            tiger_order = self._build_tiger_order(order_request)
            result = self.trade_client.place_order(tiger_order)

            if result and result.id:
                return str(result.id)
            else:
                return None
        else:
            # 模拟模式：生成模拟 broker_oid 并异步执行
            broker_oid = f"SIM-{uuid4()}"
            asyncio.create_task(self._simulate_execution(order_request, broker_oid))
            return broker_oid
    
    async def _cancel_order_at_broker(self, broker_oid: str) -> bool:
        """在 Tiger 端取消订单"""
        if not self.use_tiger_api:
            return True  # 模拟模式直接成功

        try:
            result = self.trade_client.cancel_order(broker_oid)
            return bool(result)
        except Exception as e:
            logger.error("Failed to cancel order at Tiger", broker_oid=broker_oid, error=str(e))
            return False
    
    async def _update_order_status_from_broker(self):
        """从 Tiger 更新订单状态"""
        if not self.use_tiger_api or not self.pending_orders:
            return

        try:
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
                
                old_status = self.orders[client_oid]["status"]
                new_status = self._map_tiger_order_status(order.status)
                
                if old_status != new_status.value:
                    self.orders[client_oid]["status"] = new_status.value
                    await self._send_order_update(client_oid, new_status)
                    
                    if new_status == OrderState.FILLED:
                        await self._handle_tiger_fill(client_oid, order)
                        self.pending_orders.discard(client_oid)
                    elif new_status in [OrderState.CANCELLED, OrderState.REJECTED]:
                        self.pending_orders.discard(client_oid)
                    
                    logger.info("Order status updated",
                              client_oid=client_oid,
                              old_status=old_status,
                              new_status=new_status.value)
                    
        except Exception as e:
            logger.error("Failed to update order status from Tiger", error=str(e))
    
    async def _update_account_info_from_broker(self):
        """从 Tiger 更新账户信息"""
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
                    "total_value": float(accounts[0].net_liquidation),
                    "update_time": datetime.utcnow().isoformat(),
                }
                try:
                    loop = asyncio.get_running_loop()
                    self._last_account_refresh = loop.time()
                except RuntimeError:
                    self._last_account_refresh = 0.0
                logger.info("Account info updated", account=self.account_info)
        except Exception as e:
            logger.error("Failed to update account info from Tiger", error=str(e))
    
    def _validate_order_for_broker(self, order: Dict) -> bool:
        """Tiger 特定的订单验证"""
        if self.use_tiger_api and self.config.env.env == "live":
            # 实盘环境额外检查
            if order.get('strategy') not in self.config.risk.strategy_whitelist:
                logger.warning("Strategy not whitelisted", strategy=order.get('strategy'))
                return False
            
            if order['quantity'] > 10000:
                logger.warning("Order too large", quantity=order['quantity'])
                return False
        
        return True
    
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
        if order_request['order_type'] == 'market':
            order.order_type = OrderType.MKT
        elif order_request['order_type'] == 'limit':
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
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Fill received for unknown order", client_oid=client_oid)
            return

        fill_price = float(getattr(tiger_order, "avg_fill_price", 0) or 0)
        fill_quantity = int(getattr(tiger_order, "filled_quantity", 0) or 0)
        commission = float(getattr(tiger_order, "commission", 0) or 0)

        await self._publish_fill(order, fill_price, fill_quantity, commission)
    
    async def _simulate_execution(self, order_request: Dict, broker_oid: str):
        """模拟订单执行"""
        client_oid = order_request["client_oid"]
        
        # 模拟执行延迟
        await asyncio.sleep(0.1)
        
        order = self.orders.get(client_oid)
        if not order:
            logger.warning("Order not found for simulation", client_oid=client_oid)
            return

        quantity = int(order_request.get("quantity", 0) or 0)
        if quantity <= 0:
            logger.warning("Invalid quantity for simulation", client_oid=client_oid)
            return

        # 获取参考价格
        fallback_price = float(order_request.get("price") or 0.0)
        fill_price = await self._get_reference_price(order_request["symbol"], fallback=fallback_price)
        commission = float(order_request.get("commission") or 0.0)

        # 更新订单状态
        order["status"] = OrderState.FILLED.value
        order["fill_price"] = fill_price
        order["fill_quantity"] = quantity
        order["fill_time"] = datetime.utcnow().isoformat()

        # 发送更新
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
        """从 ClickHouse 查询参考价格"""
        candidate = fallback if fallback and fallback > 0 else 0.0

        if not self.ch_client:
            return candidate or float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))

        safe_symbol = symbol.replace("'", "")
        queries = [
            f"SELECT close FROM market.bars_1m_core WHERE symbol = '{safe_symbol}' ORDER BY timestamp DESC LIMIT 1",
            f"SELECT close FROM trading.market_bars_1m_core WHERE symbol = '{safe_symbol}' ORDER BY timestamp DESC LIMIT 1",
        ]

        def _run_queries() -> Optional[float]:
            for query in queries:
                try:
                    result = self.ch_client.execute(query)
                    if result:
                        price_val = float(result[0][0])
                        if price_val > 0:
                            return price_val
                except Exception as exc:
                    logger.debug("Reference price query failed", symbol=symbol, error=str(exc))
            return None

        price = await asyncio.to_thread(_run_queries)
        if price and price > 0:
            return price

        return candidate or float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))
    
    async def _publish_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """发布成交信息"""
        if fill_quantity <= 0:
            logger.debug("Skip fill publish due to zero quantity", client_oid=order.get("client_oid"))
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
            "adapter": "tiger",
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
            logger.error("Failed to publish fill", client_oid=client_oid, error=str(exc))
            raise

        # 更新模拟账户（如果是模拟模式）
        if not self.use_tiger_api:
            self._update_paper_account_from_fill(order, fill_price, fill_quantity, commission)

        logger.info("Fill processed", client_oid=client_oid, symbol=order.get('symbol'))
    
    def _update_paper_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0,
    ) -> None:
        """根据模拟成交更新账户"""
        if self.account_info is None:
            self.account_info = dict(self._paper_account_template)

        account = self.account_info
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

        # 更新持仓
        position = self.paper_positions.get(symbol, {"quantity": 0, "last_price": fill_price})
        direction = 1 if side == "buy" else -1
        position_qty = position.get("quantity", 0) + direction * fill_quantity

        if position_qty == 0:
            self.paper_positions.pop(symbol, None)
        else:
            position["quantity"] = position_qty
            position["last_price"] = fill_price
            self.paper_positions[symbol] = position

        # 计算总价值
        total_value = cash
        for pos in self.paper_positions.values():
            total_value += abs(pos.get("quantity", 0)) * pos.get("last_price", fill_price)

        account["total_value"] = round(total_value, 2)
        account["update_time"] = datetime.utcnow().isoformat()

        logger.debug("Paper account updated", symbol=symbol, cash=account["cash"])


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