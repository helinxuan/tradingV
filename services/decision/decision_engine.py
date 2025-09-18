"""风控决策引擎"""

import argparse
import asyncio
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import structlog

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.clickhouse.client import create_client
from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from infrastructure.observability import (
    ObservabilityContext,
    SLOConfig,
    setup_observability,
    start_span,
)
from services.common import ServiceHealthServer

logger = structlog.get_logger()


@dataclass
class Position:
    """持仓信息"""

    symbol: str
    quantity: int = 0
    avg_cost: float = 0.0
    market_value: float = 0.0
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0

    @classmethod
    def empty(cls, symbol: str) -> "Position":
        return cls(symbol=symbol)

    @property
    def exposure(self) -> float:
        return self.market_value

    def apply_fill(self, side: str, quantity: int, price: float, commission: float = 0.0) -> float:
        """根据成交更新持仓并返回实现盈亏"""

        if quantity <= 0:
            return 0.0

        direction = 1 if side.lower() == "buy" else -1
        remaining_qty = quantity
        realized_pnl = 0.0

        if self.quantity == 0 or self.quantity * direction >= 0:
            total_quantity = abs(self.quantity) + remaining_qty
            weighted_cost = self.avg_cost * abs(self.quantity) + price * remaining_qty
            self.quantity += direction * remaining_qty
            if total_quantity > 0:
                self.avg_cost = weighted_cost / total_quantity
        else:
            existing_qty = abs(self.quantity)
            closing_qty = min(existing_qty, remaining_qty)
            realized_multiplier = 1 if self.quantity > 0 else -1
            realized_pnl += (price - self.avg_cost) * closing_qty * realized_multiplier
            self.quantity += direction * closing_qty
            remaining_qty -= closing_qty

            if self.quantity == 0:
                self.avg_cost = 0.0

            if remaining_qty > 0:
                self.quantity = direction * remaining_qty
                self.avg_cost = price

        self.market_value = abs(self.quantity) * price
        if self.quantity != 0:
            self.unrealized_pnl = (price - self.avg_cost) * self.quantity
        else:
            self.unrealized_pnl = 0.0

        realized_pnl -= commission
        self.realized_pnl += realized_pnl
        return realized_pnl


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
        observability: Optional[ObservabilityContext] = None,
        *,
        log_dir: Optional[str] = None,
        json_logs: Optional[bool] = None,
        trace_exporter_endpoint: Optional[str] = None,
        slo_config: Optional[SLOConfig] = None,
    ):
        self.config = config
        self.port = port

        service_name = config.service.name or "decision_engine"
        env_log_dir = os.getenv("TRADING_LOG_DIR", "logs/structured")
        resolved_log_dir = log_dir or env_log_dir
        env_log_format = os.getenv("TRADING_LOG_FORMAT", "json").lower()
        resolved_json_logs = json_logs if json_logs is not None else env_log_format != "console"
        env_trace_endpoint = os.getenv("TRADING_OTLP_GRPC")
        resolved_trace_endpoint = trace_exporter_endpoint or env_trace_endpoint
        slo_cfg = slo_config or SLOConfig()
        self.observability = observability or setup_observability(
            service_name=service_name,
            env=config.env.env,
            log_level=config.service.log_level,
            log_dir=resolved_log_dir,
            json_logs=resolved_json_logs,
            slo_config=slo_cfg,
            trace_exporter_endpoint=resolved_trace_endpoint,
        )
        self.metrics = self.observability.metrics

        self.producer = AsyncProducer(config)
        self.signal_consumer: Optional[AsyncConsumer] = None
        self.fill_consumer: Optional[AsyncConsumer] = None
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
        self.daily_order_count = 0
        self.minute_order_count = 0
        self.last_minute_reset = datetime.utcnow()
        self.current_day = self.last_minute_reset.date()
        self._peak_equity = self.total_capital
        
        # Kill-Switch 状态
        self.trading_disabled = False

        self.price_cache: Dict[str, Tuple[float, datetime]] = {}
        self.signal_topics = self._resolve_signal_topics()

        self.running = False
        self.start_time = datetime.now(timezone.utc)
        self.last_signal_time: Optional[datetime] = None
        self.last_order_time: Optional[datetime] = None
        self.last_fill_time: Optional[datetime] = None
        self.last_error: Optional[str] = None
        self._risk_task: Optional[asyncio.Task] = None
        self.last_risk_check_time: Optional[datetime] = None

        self.health_server = ServiceHealthServer(
            self.port,
            self._health_status,
            metrics_registry=self.metrics.registry,
            slo_provider=self.metrics.snapshot_slo,
        )

        logger.info("Decision engine initialized", topics=self.signal_topics)

    async def start(self):
        """启动决策引擎"""
        self.last_error = None
        await self.producer.start()
        await self._load_positions()
        await self._start_signal_consumer()
        await self._start_fill_consumer()
        await self._start_admin_consumer()
        self._risk_task = asyncio.create_task(self._risk_monitor_loop())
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
        if self.signal_consumer:
            await self.signal_consumer.stop()
        if self.fill_consumer:
            await self.fill_consumer.stop()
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

    @staticmethod
    def _ensure_utc(dt: datetime) -> datetime:
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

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
        except Exception as exc:
            logger.warning("Failed to load positions", error=str(exc))
            return

        now = datetime.utcnow()
        for row in results:
            symbol = row[0]
            position = Position(
                symbol=symbol,
                quantity=int(row[1] or 0),
                avg_cost=float(row[2] or 0.0),
                market_value=abs(float(row[3] or 0.0)),
                unrealized_pnl=float(row[4] or 0.0),
            )
            self.positions[symbol] = position
            if position.quantity != 0 and position.avg_cost > 0:
                self.price_cache[symbol] = (position.avg_cost, now)

        self._recalculate_capital()
        self._update_equity_metrics()
        logger.info("Loaded positions", count=len(self.positions))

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
            metrics=self.metrics,
            message_type="signal",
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
            metrics=self.metrics,
            message_type="fill",
        )
        await self.fill_consumer.start()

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
            metrics=self.metrics,
            message_type="admin",
        )
        await self.admin_consumer.start()

    async def _handle_signal(self, envelope: MessageEnvelope):
        """处理交易信号"""
        # 检查交易是否被禁用
        if self.trading_disabled:
            logger.warning("Signal ignored due to trading disabled by admin")
            return

        with start_span(
            "decision.handle_signal",
            trace_id=envelope.trace_id or None,
            attributes={"message.topic": ",".join(self.signal_topics)},
        ) as span:
            try:
                signal = TradeSignal.from_envelope(envelope)
                self.last_signal_time = datetime.now(timezone.utc)
                self.last_error = None
                if span is not None:
                    span.set_attribute("signal.symbol", signal.symbol)
                    span.set_attribute("signal.strategy", signal.strategy)
                    span.set_attribute("signal.type", signal.signal_type)
                    span.set_attribute("signal.strength", signal.signal_strength)
            except ValueError as exc:
                self.last_error = str(exc)
                logger.error("Invalid signal received", error=str(exc))
                if self.metrics:
                    self.metrics.record_error("signal", reason=str(exc))
                if span is not None:
                    span.record_exception(exc)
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
                if span is not None:
                    span.set_attribute("signal.skipped", True)
                return

            price = self._get_current_price(signal.symbol)
            intent = self._build_order_intent(signal, price)
            if not intent:
                logger.debug("No actionable order", symbol=signal.symbol)
                if span is not None:
                    span.set_attribute("signal.no_action", True)
                return

            risk_result = self._pre_trade_risk_check(intent)
            if span is not None:
                span.set_attribute("risk.passed", risk_result.passed)
                if not risk_result.passed:
                    span.set_attribute("risk.reason", risk_result.reason)

            if not risk_result.passed:
                logger.warning(
                    "Risk check blocked order",
                    symbol=signal.symbol,
                    reason=risk_result.reason,
                    context=risk_result.context,
                )
                return

            order = self._create_order_payload(intent)
            if span is not None:
                span.set_attribute("order.side", order.get("side"))
                span.set_attribute("order.quantity", order.get("quantity", 0))

            await self._send_order(order, trace_id=signal.signal_id or envelope.trace_id)

            if self.metrics:
                event_time = signal.timestamp or envelope.event_time
                if event_time:
                    latency = (
                        datetime.now(timezone.utc)
                        - self._ensure_utc(event_time)
                    ).total_seconds()
                    self.metrics.observe_latency("signal_to_order", latency)
                    if span is not None:
                        span.set_attribute("latency.signal_to_order", latency)

    def _build_order_intent(self, signal: TradeSignal, price: float) -> Optional[OrderIntent]:
        if price <= 0:
            return None

        target_ratio = signal.resolved_target(self.risk_config.max_position_single)
        signal.target_position = target_ratio

        current_position = self.positions.get(
            signal.symbol, Position.empty(signal.symbol)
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
        now = datetime.utcnow()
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

    def _increment_order_counters(self):
        now = datetime.utcnow()
        if (now - self.last_minute_reset).total_seconds() >= 60:
            self.minute_order_count = 0
            self.last_minute_reset = now

        if now.date() != self.current_day:
            self.daily_order_count = 0
            self.current_day = now.date()

        self.minute_order_count += 1
        self.daily_order_count += 1

    def _create_order_payload(self, intent: OrderIntent) -> Dict[str, Any]:
        now = datetime.utcnow()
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
        self._increment_order_counters()

        if self.metrics:
            self.metrics.record_throughput("orders")
            created = order.get("create_time")
            if created:
                try:
                    created_dt = datetime.fromisoformat(created)
                except ValueError:
                    created_dt = None
                if created_dt:
                    latency = (
                        datetime.now(timezone.utc)
                        - self._ensure_utc(created_dt)
                    ).total_seconds()
                    self.metrics.observe_latency("order_dispatch", latency)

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
        return f"ORD_{datetime.utcnow().strftime('%Y%m%d')}_{self.order_sequence:06d}"

    def _get_current_price(self, symbol: str) -> float:
        now = datetime.utcnow()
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
        if not self.signal_consumer or not self.fill_consumer:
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
            "create_time": datetime.utcnow().isoformat(),
        }

        await self._send_order(stop_order)

        logger.warning(
            "Stop loss triggered",
            symbol=symbol,
            quantity=position.quantity,
            loss_pct=self.risk_config.stop_loss_pct,
        )

    async def _check_anomalies(self):
        now = datetime.utcnow()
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

        position = self.positions.get(symbol, Position.empty(symbol))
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

        if self.metrics:
            self.metrics.record_throughput("fills")
            if envelope.event_time:
                latency = (
                    datetime.now(timezone.utc)
                    - self._ensure_utc(envelope.event_time)
                ).total_seconds()
                self.metrics.observe_latency("fill_end_to_end", latency)

        logger.info(
            "Position updated from fill",
            symbol=symbol,
            quantity=position.quantity,
            avg_cost=position.avg_cost,
            market_value=position.market_value,
            available_capital=self.available_capital,
            realized_pnl=realized,
        )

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
        logger.warning(
            "🚨 TRADING DISABLED by admin",
            actor=actor,
            reason=reason,
            timestamp=datetime.now(timezone.utc).isoformat()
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
                    "signal_timestamp": datetime.utcnow().isoformat(),
                    "status": "pending",
                    "create_time": datetime.utcnow().isoformat(),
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
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Override the configured log level",
    )
    parser.add_argument(
        "--log-format",
        choices=["json", "console"],
        help="Choose between structured JSON or console logs",
    )
    parser.add_argument(
        "--log-dir",
        help="Directory to persist structured logs (defaults to TRADING_LOG_DIR)",
    )
    parser.add_argument(
        "--otlp-endpoint",
        help="Optional OTLP gRPC endpoint for exporting traces",
    )

    args = parser.parse_args()

    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "decision_engine"

    if args.log_level:
        config.service.log_level = args.log_level.upper()
    elif args.verbose:
        config.service.log_level = "DEBUG"
    else:
        config.service.log_level = (config.service.log_level or "INFO").upper()

    json_logs: Optional[bool] = None
    if args.log_format:
        json_logs = args.log_format.lower() == "json"

    engine: Optional[DecisionEngine] = None

    try:
        engine = DecisionEngine(
            config,
            port=args.port,
            log_dir=args.log_dir,
            json_logs=json_logs,
            trace_exporter_endpoint=args.otlp_endpoint,
        )
        await engine.start()

        logger.info(
            "Decision engine running",
            env=args.env,
            port=args.port,
            health_endpoint=f"http://localhost:{args.port}/health",
        )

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
