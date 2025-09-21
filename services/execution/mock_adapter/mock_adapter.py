"""Mock 券商执行适配器 - 基于通用适配器基类"""

import argparse
import asyncio
import os
import sys
from datetime import datetime
from typing import Dict, Optional
from uuid import uuid4

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))))

import structlog

from configs.base import TradingConfig
from services.execution.base_adapter import BaseExecutionAdapter, OrderState
from monitoring import Observability, SLOConfig, setup_observability

logger = structlog.get_logger()


class MockAdapter(BaseExecutionAdapter):
    """
    Mock 券商执行适配器
    
    功能：
    1. 继承基类的所有通用逻辑
    2. 实现纯模拟的券商特定方法
    3. 快速响应，专为开发调试设计
    """
    
    def __init__(
        self,
        config: TradingConfig,
        port: int = 8005,
        *,
        observability: Optional[Observability] = None,
    ):
        super().__init__(config, "mock", port, observability=observability)
        
        # 模拟账户配置
        try:
            self.initial_equity = float(os.getenv("TRADING_PAPER_EQUITY", "1000000"))
        except ValueError:
            self.initial_equity = 1_000_000.0
        
        # 模拟持仓
        self.paper_positions: Dict[str, Dict[str, float]] = {}
        
        logger.info(
            "Mock adapter initialized",
            env=config.env.env,
            initial_equity=self.initial_equity,
        )
    
    # ===== 实现基类的抽象方法 =====
    
    async def _initialize_broker_resources(self):
        """初始化模拟券商资源"""
        account_id = os.getenv("TRADING_PAPER_ACCOUNT_ID", self.account_id)
        user_id = os.getenv("TRADING_USER_ID", self.user_id)
        self.account_id = account_id
        self.user_id = user_id

        self.account_info = {
            "account_id": account_id,
            "user_id": user_id,
            "cash": self.initial_equity,
            "buying_power": self.initial_equity,
            "total_value": self.initial_equity,
            "update_time": datetime.utcnow().isoformat(),
        }
        
        logger.info("Mock broker resources initialized", 
                   account_id=self.account_info["account_id"],
                   initial_equity=self.initial_equity)
    
    async def _cleanup_broker_resources(self):
        """清理模拟券商资源"""
        self.paper_positions.clear()
        logger.info("Mock broker resources cleaned up")
    
    async def _submit_order_to_broker(self, order_request: Dict) -> Optional[str]:
        """提交订单到模拟券商"""
        # 生成模拟 broker_oid
        broker_oid = f"MOCK-{uuid4().hex[:8].upper()}"
        
        # 模拟提交延迟
        await asyncio.sleep(0.01)
        
        # 异步模拟执行（基类提供的通用方法）
        asyncio.create_task(
            self._simulate_order_execution(order_request, broker_oid, delay_seconds=0.05)
        )
        
        logger.debug("Order submitted to mock broker", 
                    client_oid=order_request.get("client_oid"),
                    broker_oid=broker_oid,
                    symbol=order_request.get("symbol"))
        
        return broker_oid
    
    async def _cancel_order_at_broker(self, broker_oid: str) -> bool:
        """在模拟券商取消订单"""
        # 模拟取消延迟
        await asyncio.sleep(0.01)
        
        logger.debug("Order cancelled at mock broker", broker_oid=broker_oid)
        return True  # 模拟券商总是成功取消
    
    async def _update_order_status_from_broker(self):
        """从模拟券商更新订单状态"""
        # Mock 适配器使用基类的模拟执行，无需额外状态更新
        pass
    
    async def _update_account_info_from_broker(self):
        """从模拟券商更新账户信息"""
        if self.account_info:
            self.account_info["update_time"] = datetime.utcnow().isoformat()
            
            # 重新计算总价值（现金 + 持仓市值）
            total_value = float(self.account_info.get("cash", 0))
            for position in self.paper_positions.values():
                qty = position.get("quantity", 0)
                price = position.get("last_price", 100.0)
                total_value += abs(qty) * price
            
            self.account_info["total_value"] = round(total_value, 2)
    
    def _validate_order_for_broker(self, order: Dict) -> bool:
        """Mock 券商的订单验证"""
        # 基本字段检查
        if not order.get('symbol'):
            logger.debug("Order validation failed: missing symbol")
            return False
        
        if not order.get('side') in ['buy', 'sell']:
            logger.debug("Order validation failed: invalid side", side=order.get('side'))
            return False
        
        quantity = order.get('quantity', 0)
        if not isinstance(quantity, (int, float)) or quantity <= 0:
            logger.debug("Order validation failed: invalid quantity", quantity=quantity)
            return False
        
        # Mock 券商没有额外限制
        return True
    
    # ===== Mock 特定的辅助方法 =====
    
    async def _get_simulation_price(self, order_request: Dict) -> float:
        """获取模拟价格（重写基类方法）"""
        # 优先使用订单中的价格
        order_price = order_request.get("price")
        if order_price and float(order_price) > 0:
            return float(order_price)
        
        # 使用环境变量中的默认价格
        default_price = float(os.getenv("TRADING_PAPER_DEFAULT_PRICE", "100.0"))
        
        # 添加随机波动（模拟市场价格变化）
        import random
        price_variation = random.uniform(0.95, 1.05)  # ±5% 波动
        
        final_price = default_price * price_variation
        return round(final_price, 2)
    
    async def _update_account_from_fill(
        self,
        order: Dict,
        fill_price: float,
        fill_quantity: int,
        commission: float = 0.0
    ) -> None:
        """根据成交更新模拟账户（重写基类方法）"""
        if not self.account_info:
            await self._initialize_broker_resources()

        account = self.account_info
        side = (order.get("side") or "").lower()
        symbol = order.get("symbol")
        notional = fill_price * fill_quantity
        cash = float(account.get("cash", self.initial_equity))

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
            # 持仓归零，移除记录
            self.paper_positions.pop(symbol, None)
        else:
            # 更新持仓
            position["quantity"] = new_quantity
            position["last_price"] = fill_price
            self.paper_positions[symbol] = position

        # 更新总价值
        total_value = cash
        for pos in self.paper_positions.values():
            total_value += abs(pos.get("quantity", 0)) * pos.get("last_price", fill_price)

        account["total_value"] = round(total_value, 2)
        account["update_time"] = datetime.utcnow().isoformat()

        logger.debug("Mock account updated after fill", 
                    symbol=symbol, 
                    side=side,
                    quantity=fill_quantity,
                    price=fill_price,
                    cash=account["cash"],
                    total_value=account["total_value"])


async def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Mock execution adapter service")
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
    config.service.name = "mock_adapter"
    config.service.log_level = log_level

    metrics_port = args.metrics_port or (args.port + 1000)
    observability = setup_observability(
        service_name=config.service.name,
        environment=config.env.env,
        log_level=log_level,
        metrics_port=metrics_port,
        slo_config=SLOConfig(
            max_end_to_end_latency_seconds=1.0,
            max_consumer_lag_records=5,
        ),
    )

    adapter: Optional[MockAdapter] = None

    try:
        adapter = MockAdapter(config, port=args.port, observability=observability)
        await adapter.start()

        logger.info(
            "Mock adapter running",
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
        logger.info("Shutting down Mock adapter...")
    except Exception as exc:
        if adapter:
            adapter.last_error = str(exc)
        logger.error("Mock adapter error", error=str(exc), exc_info=True)
    finally:
        if adapter:
            await adapter.stop()


if __name__ == "__main__":
    asyncio.run(main())