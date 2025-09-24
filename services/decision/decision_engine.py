"""风控决策引擎"""

import argparse
import asyncio
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Set, Tuple

import structlog

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.clickhouse.client import create_client
from infrastructure.common.trace_id_generator import TraceIdGenerator
from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from services.common import Position, ServiceHealthServer
from monitoring import Observability, SLOConfig, setup_observability

logger = structlog.get_logger()


@dataclass
class RiskMetrics:
    """风险指标"""

    total_exposure: float = 0.0
    max_drawdown: float = 0.0
    current_drawdown: float = 0.0
    sharpe_ratio: float = 0.0
    var_95: float = 0.0
    equity: float = 0.0
    realized_pnl: float = 0.0


@dataclass
class TradeSignal:
    """标准化的交易信号"""

    symbol: str
    strategy: str
    signal_type: str
    signal_strength: float
    target_position: Optional[float]
    timestamp: datetime
    score: float = 0.0
    signal_id: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    @staticmethod
    def _parse_timestamp(raw_value: Any, fallback: datetime) -> datetime:
        if isinstance(raw_value, datetime):
            return raw_value
        if isinstance(raw_value, str):
            try:
                value = raw_value.strip()
                if value.endswith("Z"):
                    value = value[:-1] + "+00:00"
                return datetime.fromisoformat(value)
            except ValueError:
                pass
        return fallback

    @classmethod
    def from_envelope(cls, envelope: MessageEnvelope) -> "TradeSignal":
        payload = envelope.payload or {}
        symbol = payload.get("symbol")
        if not symbol:
            raise ValueError("Signal payload missing symbol")

        strategy = payload.get("strategy") or payload.get("model") or "default"
        raw_type = payload.get("signal_type") or payload.get("direction") or "hold"
        signal_type = str(raw_type).lower()

        strength = payload.get("signal_strength", payload.get("strength", 0.0))
        try:
            signal_strength = float(strength)
        except (TypeError, ValueError):
            signal_strength = 0.0

        target_position = payload.get("target_position")
        if target_position is not None:
            try:
                target_position = float(target_position)
            except (TypeError, ValueError):
                target_position = None

        timestamp = cls._parse_timestamp(payload.get("timestamp"), envelope.event_time)

        score_value = payload.get("score", signal_strength)
        try:
            score = float(score_value)
        except (TypeError, ValueError):
            score = 0.0

        signal_id = payload.get("signal_id") or envelope.trace_id

        metadata = {
            key: value
            for key, value in {
                "model_version": payload.get("model_version"),
                "features": payload.get("features"),
                "scores": payload.get("scores"),
            }.items()
            if value is not None
        }

        return cls(
            symbol=symbol,
            strategy=strategy,
            signal_type=signal_type,
            signal_strength=signal_strength,
            target_position=target_position,
            timestamp=timestamp,
            score=score,
            signal_id=signal_id,
            metadata=metadata,
        )

    def resolved_target(self, max_single: float) -> float:
        if self.target_position is not None:
            return self.target_position

        direction = 0
        if self.signal_type in {"long", "buy"}:
            direction = 1
        elif self.signal_type in {"short", "sell"}:
            direction = -1
        elif self.signal_type in {"close", "flat"}:
            return 0.0
        elif self.signal_strength != 0:
            direction = 1 if self.signal_strength > 0 else -1

        strength = min(abs(self.signal_strength), 1.0)
        return direction * strength * max_single


@dataclass
class OrderIntent:
    """订单意图"""

    signal: TradeSignal
    current_position: Position
    target_quantity: int
    order_quantity: int
    side: str
    price: float
    notional: float

    @property
    def target_value(self) -> float:
        return abs(self.target_quantity) * self.price

    @property
    def order_value(self) -> float:
        return self.notional


@dataclass
class RiskCheckResult:
    """风控检查结果"""

    passed: bool
    reason: str
    context: Dict[str, Any] = field(default_factory=dict)


class DecisionEngine:
    """风控决策引擎"""

    def __init__(
        self,
        config: TradingConfig,
        port: int = 8004,
        *,
        observability: Optional[Observability] = None,
    ):
        self.config = config
        self.port = port

        self.account_id = os.getenv("TRADING_ACCOUNT_ID") or config.env.default_account_id
        self.user_id = os.getenv("TRADING_USER_ID") or config.env.default_user_id

        self.observability = observability

        self.producer = AsyncProducer(config, observability=observability)
        self.signal_consumer: Optional[AsyncConsumer] = None
        self.fill_consumer: Optional[AsyncConsumer] = None
        self.order_consumer: Optional[AsyncConsumer] = None
        self.admin_consumer: Optional[AsyncConsumer] = None

        self.ch_client = create_client(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_http_port,
            database=config.env.clickhouse_database,
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password,
        )

        self.risk_config = config.risk
        self.positions: Dict[str, Position] = {}
        self.total_capital = 1_000_000.0
        self.available_capital = self.total_capital
        self.pending_orders: Dict[str, Dict[str, Any]] = {}
        self.order_sequence = 0

        self.risk_metrics = RiskMetrics()
        self.risk_metrics.equity = self.total_capital
        self.daily_order_count = 0
        self.minute_order_count = 0
        self.last_minute_reset = datetime.now(timezone.utc)
        self.current_day = self.last_minute_reset.date()
        self._peak_equity = self.total_capital
        
        # Kill-Switch 状态
        self.trading_disabled = False
        self._metrics_strategy_labels: Set[str] = set()

        self.price_cache: Dict[str, Tuple[float, datetime]] = {}
        self.signal_topics = self._resolve_signal_topics()

        self.running = False
        self.start_time = datetime.now(timezone.utc)
        self.last_signal_time: Optional[datetime] = None
        self.last_order_time: Optional[datetime] = None
        self.last_fill_time: Optional[datetime] = None
        self.last_error: Optional[str] = None
        self._risk_task: Optional[asyncio.Task] = None
        self._persistence_task: Optional[asyncio.Task] = None
        self.last_risk_check_time: Optional[datetime] = None

        self.health_server = ServiceHealthServer(self.port, self._health_status)

        self._set_kill_switch_metric()
        self._publish_portfolio_metrics()

        logger.info("Decision engine initialized", topics=self.signal_topics)

    async def start(self):
        """启动决策引擎"""
        self.last_error = None
        await self.producer.start()
        await self._load_positions()
        await self._load_order_sequence()
        await self._load_pending_orders()
        await self._load_trading_state()
        await self._load_order_frequency_counters()
        await self._load_capital_state()
        await self._start_signal_consumer()
        await self._start_fill_consumer()
        await self._start_order_consumer()
        await self._start_admin_consumer()
        self._risk_task = asyncio.create_task(self._risk_monitor_loop())
        self._persistence_task = asyncio.create_task(self._persist_system_state_periodically())
        
        # 处理过期的待处理订单
        await self._handle_stale_orders()
        
        self.running = True
        self.start_time = datetime.now(timezone.utc)
        await self.health_server.start()
        logger.info("Decision engine started", port=self.port)

    async def stop(self):
        """停止决策引擎"""
        self.running = False
        if self._risk_task:
            self._risk_task.cancel()
            try:
                await self._risk_task
            except asyncio.CancelledError:
                pass
            self._risk_task = None
        if hasattr(self, '_persistence_task') and self._persistence_task:
            self._persistence_task.cancel()
            try:
                await self._persistence_task
            except asyncio.CancelledError:
                pass
            self._persistence_task = None
        if self.signal_consumer:
            await self.signal_consumer.stop()
        if self.fill_consumer:
            await self.fill_consumer.stop()
        if self.order_consumer:
            await self.order_consumer.stop()
        if self.admin_consumer:
            await self.admin_consumer.stop()
        await self.producer.stop()
        self.ch_client.disconnect()
        await self.health_server.stop()
        logger.info("Decision engine stopped")

    def _resolve_signal_topics(self) -> List[str]:
        override = os.getenv("TRADING_DECISION_STRATEGIES")
        if override:
            strategies = [item.strip() for item in override.split(",") if item.strip()]
        elif self.config.risk.strategy_whitelist:
            strategies = self.config.risk.strategy_whitelist
        else:
            strategies = ["momentum"]

        topics: List[str] = []
        for strategy in strategies:
            topic = self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type="signals",
                strategy=strategy,
            )
            if topic not in topics:
                topics.append(topic)

        return topics

    async def _load_positions(self):
        """从数据库加载持仓"""
        query = """
        SELECT symbol, quantity, avg_cost, market_value, unrealized_pnl, realized_pnl, strategy, account_id, user_id
        FROM trading.positions_snapshot
        WHERE env = %(env)s
          AND account_id = %(account_id)s
          AND timestamp = (
              SELECT max(timestamp)
              FROM trading.positions_snapshot
              WHERE env = %(env)s AND account_id = %(account_id)s
          )
        """

        try:
            results = self.ch_client.execute(
                query,
                {"env": self.config.env.env, "account_id": self.account_id},
            )
        except Exception as exc:
            logger.warning("Failed to load positions", error=str(exc))
            return

        now = datetime.now(timezone.utc)
        for row in results:
            symbol = row[0]
            position = Position(
                symbol=symbol,
                quantity=int(row[1] or 0),
                avg_cost=float(row[2] or 0.0),
                market_value=abs(float(row[3] or 0.0)),
                unrealized_pnl=float(row[4] or 0.0),
                realized_pnl=float(row[5] or 0.0),
                strategy=str(row[6]) if len(row) > 6 and row[6] else "default",
                account_id=str(row[7]) if len(row) > 7 and row[7] else self.account_id,
                user_id=str(row[8]) if len(row) > 8 and row[8] else self.user_id,
            )
            self.positions[symbol] = position
            if position.quantity != 0 and position.avg_cost > 0:
                self.price_cache[symbol] = (position.avg_cost, now)

        self._recalculate_capital()
        self._update_equity_metrics()
        logger.info("Loaded positions", count=len(self.positions))

    async def _load_order_sequence(self):
        """从数据库恢复订单序列号"""
        today = datetime.now(timezone.utc).strftime('%Y%m%d')
        query = """
        SELECT client_oid FROM trading.orders_unified_core
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
          AND client_oid LIKE %(pattern)s
        ORDER BY create_time DESC
        LIMIT 1
        """
        
        try:
            result = self.ch_client.execute(
                query, 
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id, 
                    "pattern": f"ORD_{today}_%"
                }
            )
            if result:
                client_oid = result[0][0]
                # 解析序列号：ORD_20250922_000123 -> 123
                try:
                    seq_part = client_oid.split('_')[-1]
                    recovered_sequence = int(seq_part)
                    self.order_sequence = recovered_sequence
                    logger.info("恢复订单序列号", 
                              today=today,
                              last_client_oid=client_oid,
                              recovered_sequence=recovered_sequence)
                except (ValueError, IndexError) as exc:
                    logger.warning("解析订单序列号失败", 
                                 client_oid=client_oid, 
                                 error=str(exc))
            else:
                logger.info("当日无历史订单，序列号从0开始", today=today)
        except Exception as exc:
            logger.warning("无法恢复订单序列号", error=str(exc))

    async def _load_pending_orders(self):
        """从数据库恢复待处理订单"""
        query = """
        SELECT client_oid, symbol, side, order_type, quantity, price, 
               strategy, signal_id, status, create_time
        FROM trading.orders_unified_core
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
          AND status IN ('pending', 'submitted', 'partial')
        ORDER BY create_time DESC
        """
        
        # 恢复所有未完成的订单，然后根据时间进行分类处理
        
        try:
            results = self.ch_client.execute(
                query,
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id
                }
            )
            
            recovered_count = 0
            stale_count = 0
            now = datetime.now(timezone.utc)
            stale_threshold = now - timedelta(hours=1)  # 1小时阈值
            
            for row in results:
                client_oid = row[0]
                create_time = row[9]  # 从数据库结果中获取create_time
                order = {
                    "client_oid": client_oid,
                    "symbol": row[1],
                    "side": row[2],
                    "order_type": row[3],
                    "quantity": int(row[4] or 0),
                    "price": float(row[5] or 0.0),
                    "strategy": row[6] or "default",
                    "signal_id": row[7] or "",
                    "status": row[8] or "pending",
                    "create_time": create_time.isoformat() if hasattr(create_time, 'isoformat') else str(create_time),
                    "account_id": self.account_id,
                    "user_id": self.user_id,
                }
                
                # 所有订单都恢复，但标记过期订单
                if create_time < stale_threshold:
                    order["is_stale"] = True
                    stale_count += 1
                    logger.warning("发现过期待处理订单",
                                 client_oid=client_oid,
                                 symbol=order["symbol"],
                                 create_time=order["create_time"],
                                 age_hours=(now - create_time).total_seconds() / 3600)
                
                self.pending_orders[client_oid] = order
                recovered_count += 1
            
            logger.info("恢复待处理订单", 
                       total_count=recovered_count,
                       stale_count=stale_count,
                       fresh_count=recovered_count - stale_count)
                       
        except Exception as exc:
            logger.warning("无法恢复待处理订单", error=str(exc))

    async def _load_trading_state(self):
        """从数据库恢复交易状态"""
        query = """
        SELECT trading_disabled, disabled_reason, disabled_by, disabled_time
        FROM trading.system_state
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
        ORDER BY timestamp DESC
        LIMIT 1
        """
        
        try:
            result = self.ch_client.execute(
                query,
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id
                }
            )
            
            if result:
                trading_disabled = bool(result[0][0])
                disabled_reason = result[0][1] or ""
                disabled_by = result[0][2] or ""
                disabled_time = result[0][3]

                if trading_disabled:
                    self.trading_disabled = True
                    logger.warning("恢复交易禁用状态",
                                 disabled_by=disabled_by,
                                 disabled_reason=disabled_reason,
                                 disabled_time=disabled_time.isoformat() if disabled_time else None)
                else:
                    logger.info("交易状态正常")
            else:
                logger.info("未找到历史交易状态，默认启用交易")

            self._set_kill_switch_metric()

        except Exception as exc:
            # 如果表不存在或查询失败，默认启用交易
            logger.warning("无法恢复交易状态，默认启用", error=str(exc))
            self.trading_disabled = False
            self._set_kill_switch_metric()

    async def _load_order_frequency_counters(self):
        """从数据库恢复订单频率计数器"""
        now = datetime.now(timezone.utc)
        today = now.date()
        current_minute = now.replace(second=0, microsecond=0)
        
        # 恢复当日订单计数
        daily_query = """
        SELECT count(*) FROM trading.orders_unified_core
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
          AND toDate(create_time) = %(today)s
        """
        
        # 恢复当前分钟订单计数
        minute_query = """
        SELECT count(*) FROM trading.orders_unified_core
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
          AND create_time >= %(minute_start)s
          AND create_time < %(minute_end)s
        """
        
        try:
            # 当日计数
            daily_result = self.ch_client.execute(
                daily_query,
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id,
                    "today": today
                }
            )
            if daily_result:
                self.daily_order_count = int(daily_result[0][0])
                self.current_day = today
            
            # 当前分钟计数
            minute_result = self.ch_client.execute(
                minute_query,
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id,
                    "minute_start": current_minute,
                    "minute_end": current_minute + timedelta(minutes=1)
                }
            )
            if minute_result:
                self.minute_order_count = int(minute_result[0][0])
                self.last_minute_reset = current_minute
            
            logger.info("恢复订单频率计数器",
                       daily_count=self.daily_order_count,
                       minute_count=self.minute_order_count,
                       current_day=today,
                       current_minute=current_minute.isoformat())
                       
        except Exception as exc:
            logger.warning("无法恢复订单频率计数器", error=str(exc))

    async def _load_capital_state(self):
        """从数据库恢复资金状态"""
        query = """
        SELECT cash_balance, total_equity, total_pnl
        FROM trading.account_snapshot
        WHERE env = %(env)s 
          AND account_id = %(account_id)s
        ORDER BY timestamp DESC
        LIMIT 1
        """
        
        try:
            result = self.ch_client.execute(
                query,
                {
                    "env": self.config.env.env,
                    "account_id": self.account_id
                }
            )
            
            if result:
                cash_balance = float(result[0][0] or 0.0)
                total_equity = float(result[0][1] or 0.0)
                total_pnl = float(result[0][2] or 0.0)
                
                # 使用账户快照中的数据更新资金状态
                if total_equity > 0:
                    self.total_capital = total_equity
                    # 重新计算可用资金
                    self._recalculate_capital()
                    self._update_equity_metrics()

                    logger.info("恢复资金状态",
                               total_capital=self.total_capital,
                               available_capital=self.available_capital,
                               cash_balance=cash_balance,
                               total_pnl=total_pnl)
                else:
                    logger.info("账户快照数据无效，使用默认资金", 
                               total_equity=total_equity)
            else:
                logger.info("未找到账户快照，使用默认资金",
                           default_capital=self.total_capital)
                
        except Exception as exc:
            logger.warning("无法恢复资金状态", error=str(exc))

    async def _handle_stale_orders(self):
        """处理过期的待处理订单"""
        stale_orders = [
            (client_oid, order) for client_oid, order in self.pending_orders.items()
            if order.get("is_stale", False)
        ]
        
        if not stale_orders:
            return
            
        logger.info("开始处理过期待处理订单", count=len(stale_orders))
        
        for client_oid, order in stale_orders:
            try:
                # 查询订单在broker端的最新状态
                # 这里可以调用broker API查询订单状态
                # 暂时先记录警告，可以后续扩展
                
                logger.warning("过期订单需要人工处理",
                             client_oid=client_oid,
                             symbol=order["symbol"],
                             side=order["side"],
                             quantity=order["quantity"],
                             create_time=order["create_time"],
                             suggestion="建议检查broker端状态并手动处理")
                
                # 可选：自动取消过期订单（需要谨慎）
                # await self._cancel_stale_order(client_oid, order)
                
            except Exception as exc:
                logger.error("处理过期订单失败",
                           client_oid=client_oid,
                           error=str(exc))

    async def _start_signal_consumer(self):
        """启动信号消费者"""
        if not self.signal_topics:
            logger.error("No signal topics configured for decision engine")
            return

        self.signal_consumer = AsyncConsumer(
            self.config,
            self.signal_topics,
            "decision_engine",
            self._handle_signal,
            observability=self.observability,
        )
        await self.signal_consumer.start()

    async def _start_fill_consumer(self):
        """启动成交消费者"""
        fill_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="fills",
        )
        self.fill_consumer = AsyncConsumer(
            self.config,
            [fill_topic],
            "decision_engine_fills",
            self._handle_fill_event,
            observability=self.observability,
        )
        await self.fill_consumer.start()

    async def _start_order_consumer(self):
        """启动订单状态消费者"""
        order_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="orders",
        )
        self.order_consumer = AsyncConsumer(
            self.config,
            [order_topic],
            "decision_engine_orders",
            self._handle_order_status_update,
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
            "decision_engine_admin",
            self._handle_admin,
            observability=self.observability,
        )
        await self.admin_consumer.start()

    async def _handle_signal(self, envelope: MessageEnvelope):
        """处理交易信号"""
        try:
            signal = TradeSignal.from_envelope(envelope)
            self.last_signal_time = datetime.now(timezone.utc)
            self.last_error = None

            # 调试：打印接收到的 trace_id
            logger.info("收到信号",
                       symbol=signal.symbol,
                       strategy=signal.strategy,
                       envelope_trace_id=envelope.trace_id,
                       signal_id=getattr(signal, 'signal_id', 'N/A'))
        except ValueError as exc:
            self.last_error = str(exc)
            logger.error("Invalid signal received", error=str(exc))
            return

        # 检查交易是否被禁用
        if self.trading_disabled:
            logger.warning("Signal ignored due to trading disabled by admin")
            self._record_risk_block("trading_disabled", signal.strategy)
            return

        if (
            self.risk_config.strategy_whitelist
            and signal.strategy not in self.risk_config.strategy_whitelist
        ):
            logger.debug(
                "Signal strategy not whitelisted",
                symbol=signal.symbol,
                strategy=signal.strategy,
            )
            return

        price = self._get_current_price(signal.symbol)
        intent = self._build_order_intent(signal, price)
        if not intent:
            logger.debug("No actionable order", symbol=signal.symbol)
            return

        risk_result = self._pre_trade_risk_check(intent)
        if not risk_result.passed:
            logger.warning(
                "Risk check blocked order",
                symbol=signal.symbol,
                reason=risk_result.reason,
                context=risk_result.context,
            )
            self._record_risk_block(risk_result.reason, signal.strategy)
            return

        order = self._create_order_payload(intent)
        # 使用信号传递过来的 trace_id，保持完整的链路追踪
        logger.info("发送订单", 
                   symbol=signal.symbol,
                   使用的trace_id=envelope.trace_id,
                   client_oid=order.get('client_oid'))
        await self._send_order(order, trace_id=envelope.trace_id)

    def _build_order_intent(self, signal: TradeSignal, price: float) -> Optional[OrderIntent]:
        if price <= 0:
            return None

        target_ratio = signal.resolved_target(self.risk_config.max_position_single)
        signal.target_position = target_ratio

        current_position = self.positions.get(
            signal.symbol,
            Position.empty(
                signal.symbol,
                strategy=signal.strategy,
                account_id=self.account_id,
                user_id=self.user_id,
            ),
        )

        target_shares = target_ratio * self.total_capital / price
        target_quantity = int(round(target_shares))
        if target_quantity == 0 and abs(target_ratio) > 0:
            target_quantity = 1 if target_ratio > 0 else -1

        order_quantity = target_quantity - current_position.quantity
        if order_quantity == 0:
            return None

        side = "buy" if order_quantity > 0 else "sell"
        order_size = abs(order_quantity)
        if order_size < 1:
            return None

        notional = order_size * price
        return OrderIntent(
            signal=signal,
            current_position=current_position,
            target_quantity=target_quantity,
            order_quantity=order_quantity,
            side=side,
            price=price,
            notional=notional,
        )

    def _pre_trade_risk_check(self, intent: OrderIntent) -> RiskCheckResult:
        symbol = intent.signal.symbol

        if symbol in self.risk_config.symbol_blacklist:
            return RiskCheckResult(False, "Symbol in blacklist", {"symbol": symbol})

        if self.risk_config.symbol_whitelist and symbol not in self.risk_config.symbol_whitelist:
            return RiskCheckResult(False, "Symbol not in whitelist", {"symbol": symbol})

        if any(order.get("symbol") == symbol for order in self.pending_orders.values()):
            return RiskCheckResult(False, "Existing pending order", {"symbol": symbol})

        freq_reason = self._check_order_frequency()
        if freq_reason:
            return RiskCheckResult(False, freq_reason)

        single_limit = self.risk_config.max_position_single * self.total_capital
        projected_symbol_value = intent.target_value
        if projected_symbol_value > single_limit + 1e-6:
            return RiskCheckResult(
                False,
                "Exceeds single position limit",
                {"projected": projected_symbol_value, "limit": single_limit},
            )

        total_exposure = sum(position.market_value for position in self.positions.values())
        current_symbol_exposure = intent.current_position.market_value
        projected_total_exposure = total_exposure - current_symbol_exposure + projected_symbol_value
        total_limit = self.risk_config.max_position_total * self.total_capital
        if projected_total_exposure > total_limit + 1e-6:
            return RiskCheckResult(
                False,
                "Exceeds total exposure limit",
                {"projected": projected_total_exposure, "limit": total_limit},
            )

        if intent.side == "buy" and intent.notional > self.available_capital:
            return RiskCheckResult(
                False,
                "Insufficient capital",
                {"required": intent.notional, "available": self.available_capital},
            )

        if self.risk_metrics.current_drawdown > self.risk_config.max_drawdown_pct:
            return RiskCheckResult(
                False,
                "Drawdown limit exceeded",
                {
                    "current": self.risk_metrics.current_drawdown,
                    "limit": self.risk_config.max_drawdown_pct,
                },
            )

        return RiskCheckResult(True, "passed", {"projected_notional": projected_symbol_value})

    def _check_order_frequency(self) -> Optional[str]:
        now = datetime.now(timezone.utc)
        if (now - self.last_minute_reset).total_seconds() >= 60:
            self.minute_order_count = 0
            self.last_minute_reset = now

        if now.date() != self.current_day:
            self.daily_order_count = 0
            self.current_day = now.date()

        if self.minute_order_count >= self.risk_config.max_orders_per_minute:
            return "Order frequency limit exceeded (per minute)"

        if self.daily_order_count >= self.risk_config.max_orders_per_day:
            return "Order frequency limit exceeded (per day)"

        return None

    def _increment_order_counters(self, strategy: Optional[str]):
        now = datetime.now(timezone.utc)
        if (now - self.last_minute_reset).total_seconds() >= 60:
            self.minute_order_count = 0
            self.last_minute_reset = now

        if now.date() != self.current_day:
            self.daily_order_count = 0
            self.current_day = now.date()

        self.minute_order_count += 1
        self.daily_order_count += 1
        self._increment_strategy_counter("quant_order_total", strategy)

    def _create_order_payload(self, intent: OrderIntent) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        client_oid = self._generate_order_id()
        quantity = abs(intent.order_quantity)
        order = {
            "client_oid": client_oid,
            "symbol": intent.signal.symbol,
            "side": intent.side,
            "order_type": "market",
            "quantity": quantity,
            "price": round(intent.price, 4),
            "notional": round(intent.notional, 2),
            "target_quantity": intent.target_quantity,
            "target_position": round(intent.signal.target_position or 0.0, 4),
            "strategy": intent.signal.strategy,
            "signal_id": intent.signal.signal_id,
            "signal_strength": intent.signal.signal_strength,
            "signal_timestamp": intent.signal.timestamp.isoformat(),
            "account_id": self.account_id,
            "user_id": self.user_id,
            "status": "pending",
            "create_time": now.isoformat(),
        }

        if intent.signal.metadata:
            order["metadata"] = intent.signal.metadata

        return order

    async def _send_order(self, order: Dict[str, Any], trace_id: Optional[str] = None):
        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="orders",
        )

        try:
            await self.producer.send_message(
                topic=topic,
                payload=order,
                key=order["symbol"],
                source="decision_engine",
                trace_id=trace_id,
            )
            self.last_order_time = datetime.now(timezone.utc)
            self.last_error = None
        except Exception as exc:
            self.last_error = str(exc)
            logger.error(
                "Failed to send order",
                client_oid=order.get("client_oid"),
                symbol=order.get("symbol"),
                error=str(exc),
            )
            raise

        self.pending_orders[order["client_oid"]] = order
        self._increment_order_counters(order.get("strategy"))

        logger.info(
            "Order sent",
            client_oid=order["client_oid"],
            symbol=order["symbol"],
            side=order["side"],
            quantity=order["quantity"],
            target_position=order.get("target_position"),
        )

    def _generate_order_id(self) -> str:
        self.order_sequence += 1
        return f"ORD_{datetime.now(timezone.utc).strftime('%Y%m%d')}_{self.order_sequence:06d}"

    def _generate_meaningful_trace_id(self, signal: TradeSignal) -> str:
        """生成更有意义的 trace_id"""
        return TraceIdGenerator.generate_trading_trace_id(
            symbol=signal.symbol,
            strategy=signal.strategy,
            target_position=signal.target_position
        )

    def _get_current_price(self, symbol: str) -> float:
        now = datetime.now(timezone.utc)
        cached = self.price_cache.get(symbol)
        if cached and (now - cached[1]).total_seconds() < 60:
            return cached[0]

        query = f"""
        SELECT close FROM market.bars_1m_core
        WHERE symbol = '{symbol}'
        ORDER BY timestamp DESC
        LIMIT 1
        """

        try:
            result = self.ch_client.execute(query)
            if result:
                price = float(result[0][0])
                self.price_cache[symbol] = (price, now)
                return price
        except Exception as exc:
            logger.warning("Failed to get price", symbol=symbol, error=str(exc))

        default_price = 100.0
        self.price_cache[symbol] = (default_price, now)
        return default_price

    async def _risk_monitor_loop(self):
        while True:
            try:
                await asyncio.sleep(60)
                await self._update_risk_metrics()
                await self._check_stop_loss()
                await self._check_anomalies()
                self.last_risk_check_time = datetime.now(timezone.utc)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.last_error = str(exc)
                logger.error("Risk monitor error", error=str(exc))

    def _health_status(self) -> Dict[str, Any]:
        status = "healthy" if self.running else "starting"
        if not self.signal_consumer or not self.fill_consumer or not self.order_consumer:
            status = "degraded"
        if self.last_error:
            status = "warning"

        details: Dict[str, Any] = {
            "service": "decision_engine",
            "running": self.running,
            "pending_orders": len(self.pending_orders),
            "positions": len(self.positions),
            "last_signal_time": self._format_dt(self.last_signal_time),
            "last_order_time": self._format_dt(self.last_order_time),
            "last_fill_time": self._format_dt(self.last_fill_time),
            "last_risk_check": self._format_dt(self.last_risk_check_time),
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

    def _get_metrics(self):
        if not self.observability:
            return None
        metrics = self.observability.metrics
        if metrics and hasattr(metrics, "quant_equity"):
            return metrics
        return None

    @staticmethod
    def _normalize_strategy(strategy: Optional[str]) -> str:
        if not strategy:
            return "default"
        normalized = str(strategy).strip()
        return normalized or "default"

    @staticmethod
    def _sanitize_rule(rule: Optional[str]) -> str:
        if not rule:
            return "unknown"
        cleaned = re.sub(r"[^0-9A-Za-z]+", "_", str(rule)).strip("_")
        return cleaned.lower() or "unknown"

    def _increment_strategy_counter(
        self, metric_name: str, strategy: Optional[str], value: float = 1.0
    ) -> None:
        metrics = self._get_metrics()
        if not metrics or not hasattr(metrics, metric_name):
            return
        counter = getattr(metrics, metric_name)
        env = self.config.env.env
        normalized = self._normalize_strategy(strategy)
        counter.labels(env, "All").inc(value)
        counter.labels(env, normalized).inc(value)

    def _record_risk_block(self, rule: str, strategy: Optional[str]) -> None:
        metrics = self._get_metrics()
        if not metrics or not hasattr(metrics, "quant_risk_block_total"):
            return
        env = self.config.env.env
        normalized_strategy = self._normalize_strategy(strategy)
        normalized_rule = self._sanitize_rule(rule)
        metrics.quant_risk_block_total.labels(env, "All", normalized_rule).inc()
        metrics.quant_risk_block_total.labels(
            env, normalized_strategy, normalized_rule
        ).inc()

    def _set_kill_switch_metric(self) -> None:
        metrics = self._get_metrics()
        if not metrics or not hasattr(metrics, "quant_kill_switch_state"):
            return
        metrics.quant_kill_switch_state.labels(self.config.env.env).set(
            1 if self.trading_disabled else 0
        )

    def _publish_portfolio_metrics(self) -> None:
        metrics = self._get_metrics()
        if not metrics:
            return

        env = self.config.env.env
        total_gross = 0.0
        total_net = 0.0
        strategy_gross: Dict[str, float] = {}
        strategy_net: Dict[str, float] = {}

        for position in self.positions.values():
            strategy = self._normalize_strategy(getattr(position, "strategy", None))
            gross = float(position.market_value or 0.0)
            qty = position.quantity
            price = gross / abs(qty) if qty else 0.0
            net = qty * price

            strategy_gross[strategy] = strategy_gross.get(strategy, 0.0) + gross
            strategy_net[strategy] = strategy_net.get(strategy, 0.0) + net
            total_gross += gross
            total_net += net

        metrics.quant_equity.labels(env, "All").set(float(self.risk_metrics.equity))
        metrics.quant_cash_balance.labels(env, "All").set(float(self.available_capital))
        metrics.quant_gross_exposure.labels(env, "All").set(total_gross)
        metrics.quant_net_exposure.labels(env, "All").set(total_net)

        current_strategies = set(strategy_gross.keys())
        for strategy, gross in strategy_gross.items():
            metrics.quant_gross_exposure.labels(env, strategy).set(gross)
            metrics.quant_net_exposure.labels(env, strategy).set(
                strategy_net.get(strategy, 0.0)
            )

        for stale_strategy in self._metrics_strategy_labels - current_strategies:
            metrics.quant_gross_exposure.labels(env, stale_strategy).set(0.0)
            metrics.quant_net_exposure.labels(env, stale_strategy).set(0.0)

        self._metrics_strategy_labels = current_strategies

    async def _update_risk_metrics(self):
        self._recalculate_capital()
        self._update_equity_metrics()
        logger.debug(
            "Risk metrics updated",
            exposure=self.risk_metrics.total_exposure,
            drawdown=self.risk_metrics.current_drawdown,
            equity=self.risk_metrics.equity,
        )

    async def _check_stop_loss(self):
        for position in list(self.positions.values()):
            if position.quantity == 0 or position.avg_cost == 0:
                continue

            basis = abs(position.quantity) * position.avg_cost
            if basis <= 0:
                continue

            loss_pct = max(0.0, -position.unrealized_pnl / basis)
            if loss_pct >= self.risk_config.stop_loss_pct:
                await self._trigger_stop_loss(position.symbol, position)

    async def _trigger_stop_loss(self, symbol: str, position: Position):
        if position.quantity == 0:
            return

        stop_order = {
            "client_oid": self._generate_order_id(),
            "symbol": symbol,
            "side": "sell" if position.quantity > 0 else "buy",
            "order_type": "market",
            "quantity": abs(position.quantity),
            "reason": "stop_loss",
            "strategy": "risk_guard",
            "target_position": 0.0,
            "account_id": self.account_id,
            "user_id": self.user_id,
            "create_time": datetime.now(timezone.utc).isoformat(),
        }

        await self._send_order(stop_order)

        logger.warning(
            "Stop loss triggered",
            symbol=symbol,
            quantity=position.quantity,
            loss_pct=self.risk_config.stop_loss_pct,
        )

    async def _check_anomalies(self):
        now = datetime.now(timezone.utc)
        for oid, order in list(self.pending_orders.items()):
            try:
                order_time = datetime.fromisoformat(order.get("create_time", now.isoformat()))
            except ValueError:
                order_time = now

            if (now - order_time).total_seconds() > 300:
                logger.warning("Order timeout detected", client_oid=oid, symbol=order.get("symbol"))

    async def _handle_fill_event(self, envelope: MessageEnvelope):
        fill = envelope.payload or {}
        symbol = fill.get("symbol")
        client_oid = fill.get("client_oid")
        side = (fill.get("side") or "").lower()
        quantity = int(fill.get("fill_quantity", 0) or 0)
        price = float(fill.get("fill_price", 0) or 0.0)
        commission = float(fill.get("commission", 0) or 0.0)

        if not symbol or quantity <= 0 or price <= 0 or side not in {"buy", "sell"}:
            logger.debug("Ignored fill", symbol=symbol, side=side, quantity=quantity, price=price)
            return

        existing_position = self.positions.get(symbol)
        if existing_position:
            position = existing_position
            if not position.account_id:
                position.account_id = self.account_id
            if not position.user_id:
                position.user_id = self.user_id
        else:
            position = Position.empty(
                symbol,
                strategy=fill.get("strategy") or "default",
                account_id=self.account_id,
                user_id=self.user_id,
            )
        strategy = fill.get("strategy")
        if strategy:
            position.strategy = strategy
        realized = position.apply_fill(side, quantity, price, commission)

        if position.quantity == 0:
            self.positions.pop(symbol, None)
        else:
            self.positions[symbol] = position

        if client_oid and client_oid in self.pending_orders:
            self.pending_orders.pop(client_oid, None)

        now_ts = datetime.now(timezone.utc)
        self.price_cache[symbol] = (price, now_ts)
        self.last_fill_time = now_ts
        self.last_error = None

        self._recalculate_capital()
        self._update_equity_metrics()
        self.risk_metrics.realized_pnl += realized
        self._increment_strategy_counter("quant_order_filled_total", strategy)

        logger.info(
            "Position updated from fill",
            symbol=symbol,
            quantity=position.quantity,
            avg_cost=position.avg_cost,
            market_value=position.market_value,
            available_capital=self.available_capital,
            realized_pnl=realized,
        )

    async def _handle_order_status_update(self, envelope: MessageEnvelope):
        """处理订单状态更新"""
        try:
            payload = envelope.payload or {}
            client_oid = payload.get("client_oid")
            status = payload.get("status", "").lower()
            
            if not client_oid:
                return
                
            # 只处理我们发出的订单状态更新
            if client_oid not in self.pending_orders:
                return
                
            logger.info("收到订单状态更新",
                       client_oid=client_oid,
                       old_status=self.pending_orders[client_oid].get("status"),
                       new_status=status,
                       symbol=payload.get("symbol"))
            
            # 更新内存中的订单状态
            self.pending_orders[client_oid].update({
                "status": status,
                "update_time": datetime.now(timezone.utc).isoformat(),
                "broker_oid": payload.get("broker_oid") or self.pending_orders[client_oid].get("broker_oid"),
            })
            
            # 如果订单完成（成交、取消、拒绝），从待处理列表中移除
            if status in {"filled", "cancelled", "rejected"}:
                removed_order = self.pending_orders.pop(client_oid, None)
                if removed_order:
                    logger.info("订单从待处理列表移除",
                               client_oid=client_oid,
                               final_status=status,
                               symbol=removed_order.get("symbol"),
                               reason="订单已完成")
                               
                    # 如果是取消或拒绝，需要释放预占用的资金
                    if status in {"cancelled", "rejected"}:
                        await self._release_order_capital(removed_order)
                    if status == "rejected":
                        self._increment_strategy_counter(
                            "quant_order_reject_total",
                            removed_order.get("strategy"),
                        )

        except Exception as exc:
            logger.error("处理订单状态更新失败",
                        error=str(exc),
                        trace_id=envelope.trace_id)

    async def _release_order_capital(self, order: Dict[str, Any]):
        """释放被取消/拒绝订单占用的资金"""
        try:
            if order.get("side") == "buy":
                # 买单被取消，释放预占用资金
                notional = float(order.get("notional", 0))
                if notional > 0:
                    self.available_capital += notional
                    logger.info("释放订单占用资金",
                               client_oid=order.get("client_oid"),
                               released_amount=notional,
                               new_available_capital=self.available_capital)
                    self._publish_portfolio_metrics()
        except Exception as exc:
            logger.error("释放订单资金失败", error=str(exc))

    def _recalculate_capital(self):
        used_capital = sum(position.market_value for position in self.positions.values())
        self.available_capital = max(self.total_capital - used_capital, 0.0)

    def _update_equity_metrics(self):
        exposure = sum(position.market_value for position in self.positions.values())
        portfolio_value = self.available_capital + exposure
        self.risk_metrics.total_exposure = (
            exposure / self.total_capital if self.total_capital else 0.0
        )
        self.risk_metrics.equity = portfolio_value
        self._peak_equity = max(self._peak_equity, portfolio_value)

        if self._peak_equity > 0:
            drawdown = (self._peak_equity - portfolio_value) / self._peak_equity
        else:
            drawdown = 0.0

        self.risk_metrics.current_drawdown = max(drawdown, 0.0)
        self.risk_metrics.max_drawdown = max(
            self.risk_metrics.max_drawdown, self.risk_metrics.current_drawdown
        )
        self._publish_portfolio_metrics()

    async def _handle_admin(self, envelope: MessageEnvelope):
        """处理管理员命令"""
        try:
            payload = envelope.payload or {}
            action = (payload.get("action") or "").lower()
            actor = payload.get("triggered_by") or payload.get("actor") or "unknown"
            reason = payload.get("reason") or "Manual trigger"

            logger.info("Admin action received", action=action, actor=actor, reason=reason)

            # live 环境白名单校验
            if self.config.env.env == "live":
                whitelist_env = os.getenv("TRADING_LIVE_ADMIN_WHITELIST", "")
                whitelist = {x.strip() for x in whitelist_env.split(",") if x.strip()}
                if whitelist and actor not in whitelist:
                    logger.warning(
                        "Admin action rejected (not in whitelist)",
                        action=action,
                        actor=actor,
                        whitelist=list(whitelist)
                    )
                    return

            # 执行管理员命令
            if action == "disable_trading":
                await self._admin_disable_trading(actor, reason)
            elif action == "enable_trading":
                await self._admin_enable_trading(actor, reason)
            elif action == "flatten_all_positions":
                await self._admin_flatten_all_positions(actor, reason)
            elif action == "emergency":
                # 紧急模式：禁用交易 + 平仓所有持仓
                await self._admin_disable_trading(actor, f"Emergency: {reason}")
                await self._admin_flatten_all_positions(actor, f"Emergency: {reason}")
            else:
                logger.warning("Unknown admin action", action=action, actor=actor)

        except Exception as exc:
            self.last_error = str(exc)
            logger.error("Failed to handle admin command", error=str(exc))

    async def _admin_disable_trading(self, actor: str, reason: str):
        """禁用交易"""
        self.trading_disabled = True

        # 持久化交易禁用状态
        await self._persist_trading_state(
            trading_disabled=True,
            disabled_reason=reason,
            disabled_by=actor
        )

        self._set_kill_switch_metric()

        logger.warning(
            "🚨 TRADING DISABLED by admin",
            actor=actor,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat()
        )

    async def _admin_enable_trading(self, actor: str, reason: str):
        """重新启用交易"""
        self.trading_disabled = False

        await self._persist_trading_state(
            trading_disabled=False,
            disabled_reason=reason,
            disabled_by=actor,
        )

        self._set_kill_switch_metric()

        logger.warning(
            "✅ TRADING ENABLED by admin",
            actor=actor,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat(),
        )

    async def _admin_flatten_all_positions(self, actor: str, reason: str):
        """平仓所有持仓"""
        positions_to_flatten = [
            (symbol, pos) for symbol, pos in self.positions.items()
            if pos.quantity != 0
        ]

        if not positions_to_flatten:
            logger.info("No positions to flatten", actor=actor)
            return

        logger.warning(
            "🚨 FLATTENING ALL POSITIONS by admin",
            actor=actor,
            reason=reason,
            positions_count=len(positions_to_flatten),
            timestamp=datetime.now(timezone.utc).isoformat()
        )

        for symbol, position in positions_to_flatten:
            try:
                # 生成平仓订单
                side = "sell" if position.quantity > 0 else "buy"
                quantity = abs(position.quantity)
                price = self._get_current_price(symbol)

                order = {
                    "client_oid": self._generate_order_id(),
                    "symbol": symbol,
                    "side": side,
                    "order_type": "market",
                    "quantity": quantity,
                    "price": round(price, 4),
                    "notional": round(quantity * price, 2),
                    "target_quantity": 0,
                    "target_position": 0.0,
                    "strategy": "admin_flatten",
                    "signal_id": f"admin_flatten_{actor}",
                    "signal_strength": 0.0,
                    "signal_timestamp": datetime.now(timezone.utc).isoformat(),
                    "status": "pending",
                    "create_time": datetime.now(timezone.utc).isoformat(),
                    "admin_action": "flatten_all_positions",
                    "admin_actor": actor,
                    "admin_reason": reason,
                }

                await self._send_order(order, trace_id=f"admin_flatten_{symbol}_{actor}")

                logger.info(
                    "Flatten order sent",
                    symbol=symbol,
                    side=side,
                    quantity=quantity,
                    client_oid=order["client_oid"],
                    actor=actor
                )

            except Exception as exc:
                logger.error(
                    "Failed to send flatten order",
                    symbol=symbol,
                    error=str(exc),
                    actor=actor
                )

    async def _persist_trading_state(self, trading_disabled: bool, 
                                   disabled_reason: str = "", 
                                   disabled_by: str = ""):
        """持久化交易状态到数据库"""
        try:
            # 直接插入状态记录，表结构由DDL定义
            insert_sql = """
            INSERT INTO trading.system_state 
            (timestamp, env, account_id, trading_disabled, disabled_reason, disabled_by, disabled_time)
            VALUES (%(timestamp)s, %(env)s, %(account_id)s, %(trading_disabled)s, %(disabled_reason)s, %(disabled_by)s, %(disabled_time)s)
            """
            
            now = datetime.now(timezone.utc)
            self.ch_client.execute(insert_sql, {
                "timestamp": now,
                "env": self.config.env.env,
                "account_id": self.account_id,
                "trading_disabled": 1 if trading_disabled else 0,
                "disabled_reason": disabled_reason,
                "disabled_by": disabled_by,
                "disabled_time": now
            })
            
            logger.info("交易状态已持久化", 
                       trading_disabled=trading_disabled,
                       disabled_by=disabled_by)
                       
        except Exception as exc:
            logger.error("持久化交易状态失败", error=str(exc))

    async def _persist_system_state_periodically(self):
        """定期持久化系统状态"""
        while self.running:
            try:
                await asyncio.sleep(300)  # 每5分钟持久化一次
                
                # 持久化关键指标到account_snapshot表
                await self._persist_account_snapshot()
                
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("定期状态持久化失败", error=str(exc))

    async def _persist_account_snapshot(self):
        """持久化账户快照"""
        try:
            # 使用现有的表结构插入快照数据
            insert_sql = """
            INSERT INTO trading.account_snapshot 
            (timestamp, cash_balance, total_equity, buying_power, margin_used, 
             daily_pnl, total_pnl, account_id, user_id, env)
            VALUES (%(timestamp)s, %(cash_balance)s, %(total_equity)s, %(buying_power)s, 
                    %(margin_used)s, %(daily_pnl)s, %(total_pnl)s, %(account_id)s, 
                    %(user_id)s, %(env)s)
            """
            
            total_exposure = sum(position.market_value for position in self.positions.values())
            
            self.ch_client.execute(insert_sql, {
                "timestamp": datetime.now(timezone.utc),
                "cash_balance": self.available_capital,
                "total_equity": self.total_capital,
                "buying_power": self.available_capital,  # 简化为可用资金
                "margin_used": total_exposure,  # 使用总敞口作为已用保证金
                "daily_pnl": 0.0,  # 暂时设为0，需要更复杂的计算
                "total_pnl": self.risk_metrics.realized_pnl,
                "account_id": self.account_id,
                "user_id": self.user_id,
                "env": self.config.env.env
            })
            
        except Exception as exc:
            logger.error("持久化账户快照失败", error=str(exc))

async def main():
    parser = argparse.ArgumentParser(description="Decision engine service")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8004,
        help="HTTP port for health checks (default: 8004)",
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
    config.service.name = "decision_engine"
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

    engine: Optional[DecisionEngine] = None

    try:
        engine = DecisionEngine(config, port=args.port, observability=observability)
        await engine.start()

        logger.info(
            "Decision engine running",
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
        logger.info("Shutting down decision engine...")
    except Exception as exc:
        if engine:
            engine.last_error = str(exc)
        logger.error("Decision engine error", error=str(exc), exc_info=True)
    finally:
        if engine:
            await engine.stop()


if __name__ == "__main__":
    asyncio.run(main())
