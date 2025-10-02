"""订单与成交持久化服务。

消费 Kafka 中的订单/成交事件，写入 ClickHouse 真相库，并在每次成交后
维护实时的持仓与账户快照，确保交易链路具备恢复能力与审计追溯。"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

import structlog

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.clickhouse.client import create_client
from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from monitoring import Observability, SLOConfig, setup_observability
from services.common import Position, ServiceHealthServer
from services.common.risk_reasons import normalize_reason_code, translate_reason_code

logger = structlog.get_logger()


def _parse_datetime(value: Any, fallback: datetime) -> datetime:
    """Parse ISO8601 strings into aware datetimes."""

    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

    if isinstance(value, str):
        text = value.strip()
        if not text:
            return fallback
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            parsed = datetime.fromisoformat(text)
            if parsed.tzinfo is None:
                parsed = parsed.replace(tzinfo=timezone.utc)
            return parsed
        except ValueError:
            logger.debug("Failed to parse datetime string", value=value)

    return fallback


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


class OrderPersistenceService:
    """Bridge Kafka events into ClickHouse storage for orders/fills/positions."""

    ORDER_COLUMNS: Sequence[str] = (
        "client_oid",
        "broker_oid",
        "symbol",
        "side",
        "order_type",
        "quantity",
        "price",
        "status",
        "strategy",
        "signal_id",
        "account_id",
        "user_id",
        "create_time",
        "update_time",
        "env",
        "trace_id",
    )

    FILL_COLUMNS: Sequence[str] = (
        "fill_id",
        "client_oid",
        "broker_oid",
        "symbol",
        "side",
        "fill_price",
        "fill_quantity",
        "commission",
        "fill_time",
        "strategy",
        "account_id",
        "user_id",
        "env",
        "trace_id",
    )

    RISK_COLUMNS: Sequence[str] = (
        "event_id",
        "event_time",
        "symbol",
        "strategy",
        "side",
        "order_quantity",
        "notional",
        "reason_code",
        "reason",
        "context",
        "signal_id",
        "signal_strength",
        "target_position",
        "signal_time",
        "account_id",
        "user_id",
        "env",
        "trace_id",
    )

    POSITION_COLUMNS: Sequence[str] = (
        "timestamp",
        "symbol",
        "quantity",
        "avg_cost",
        "market_value",
        "unrealized_pnl",
        "realized_pnl",
        "total_pnl",
        "strategy",
        "account_id",
        "user_id",
        "env",
    )

    ACCOUNT_COLUMNS: Sequence[str] = (
        "timestamp",
        "cash_balance",
        "total_equity",
        "buying_power",
        "margin_used",
        "daily_pnl",
        "total_pnl",
        "account_id",
        "user_id",
        "env",
    )

    def __init__(
        self,
        config: TradingConfig,
        port: int = 8006,
        *,
        observability: Optional[Observability] = None,
    ):
        self.config = config
        self.port = port
        self.observability = observability
        self.account_id = os.getenv("TRADING_ACCOUNT_ID") or config.env.default_account_id
        self.user_id = os.getenv("TRADING_USER_ID") or config.env.default_user_id

        self.ch_client = create_client(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_http_port,
            database=config.env.clickhouse_database,
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password,
        )
        
        # Kafka 生产者用于发布账户和持仓更新
        self.producer = AsyncProducer(config, observability=observability)

        self.order_consumer: Optional[AsyncConsumer] = None
        self.fill_consumer: Optional[AsyncConsumer] = None
        self.risk_consumer: Optional[AsyncConsumer] = None

        self.orders_state: Dict[str, Dict[str, Any]] = {}
        self.positions: Dict[str, Position] = {}
        self._closed_position_records: List[Dict[str, Any]] = []

        self.initial_equity = _safe_float(os.getenv("TRADING_INITIAL_EQUITY"), 1_000_000.0)
        self.cash_balance = self.initial_equity
        self.total_equity = self.initial_equity
        self.total_pnl = 0.0
        self.realized_pnl_total = 0.0

        self.last_order_event: Optional[datetime] = None
        self.last_fill_event: Optional[datetime] = None
        self.last_risk_event: Optional[datetime] = None
        self.last_snapshot_time: Optional[datetime] = None
        self.last_error: Optional[str] = None

        self._lock = asyncio.Lock()
        self.running = False

        self.health_server = ServiceHealthServer(self.port, self._health_status)

        logger.info("Order persistence service initialized", port=self.port)

    async def start(self) -> None:
        """Start the service."""

        self.last_error = None
        await asyncio.to_thread(self._load_previous_state)
        await self._start_consumers()
        await self.health_server.start()
        self.running = True
        logger.info("Order persistence service started", port=self.port)

    async def stop(self) -> None:
        """Stop the service and flush latest snapshots."""

        self.running = False

        if self.fill_consumer:
            await self.fill_consumer.stop()
        if self.order_consumer:
            await self.order_consumer.stop()
        if self.risk_consumer:
            await self.risk_consumer.stop()
        if self.producer:
            await self.producer.stop()

        if self.positions or self._closed_position_records:
            await asyncio.to_thread(self._flush_snapshots_now)

        await self.health_server.stop()
        self.ch_client.disconnect()
        logger.info("Order persistence service stopped")

    async def _start_consumers(self) -> None:
        order_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="orders",
        )
        fill_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="fills",
        )
        risk_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type="risk",
        )

        self.order_consumer = AsyncConsumer(
            self.config,
            [order_topic],
            "order_persistence_orders",
            self._handle_order_event,
            observability=self.observability,
        )
        self.fill_consumer = AsyncConsumer(
            self.config,
            [fill_topic],
            "order_persistence_fills",
            self._handle_fill_event,
            observability=self.observability,
        )
        self.risk_consumer = AsyncConsumer(
            self.config,
            [risk_topic],
            "order_persistence_risk",
            self._handle_risk_event,
            observability=self.observability,
        )

        await self.order_consumer.start()
        await self.fill_consumer.start()
        await self.risk_consumer.start()
        await self.producer.start()

    async def _handle_order_event(self, envelope: MessageEnvelope) -> None:
        async with self._lock:
            try:
                record = self._merge_order_state(envelope)
                if not record:
                    return
                await asyncio.to_thread(self._insert_order_row, record)
                self.last_error = None
                self.last_order_event = datetime.now(timezone.utc)
            except Exception as exc:  # pragma: no cover - defensive
                self.last_error = str(exc)
                logger.error("Failed to persist order", error=str(exc), trace_id=envelope.trace_id)

    async def _handle_fill_event(self, envelope: MessageEnvelope) -> None:
        async with self._lock:
            try:
                fill_record = self._build_fill_record(envelope)
                if not fill_record:
                    return

                await asyncio.to_thread(self._insert_fill_row, fill_record)

                order_state = self._update_order_from_fill(fill_record)
                if order_state:
                    await asyncio.to_thread(self._insert_order_row, order_state)

                realized = self._apply_fill_to_portfolio(fill_record)
                self.realized_pnl_total += realized

                snapshot_ts = fill_record["fill_time"]
                await asyncio.to_thread(self._persist_positions_snapshot, snapshot_ts)
                await asyncio.to_thread(self._persist_account_snapshot, snapshot_ts)
                
                # 发布实时更新到Kafka
                await self._publish_position_updates(snapshot_ts)
                await self._publish_account_update(snapshot_ts)

                self.last_fill_event = datetime.now(timezone.utc)
                self.last_error = None
            except Exception as exc:  # pragma: no cover - defensive
                self.last_error = str(exc)
                logger.error("Failed to persist fill", error=str(exc), trace_id=envelope.trace_id)

    async def _handle_risk_event(self, envelope: MessageEnvelope) -> None:
        async with self._lock:
            try:
                record = self._build_risk_event_record(envelope)
                if not record:
                    return

                await asyncio.to_thread(self._insert_risk_event_row, record)
                self.last_risk_event = datetime.now(timezone.utc)
                self.last_error = None
            except Exception as exc:  # pragma: no cover - defensive
                self.last_error = str(exc)
                logger.error("Failed to persist risk event", error=str(exc), trace_id=envelope.trace_id)

    # ----- state loading -----

    def _load_previous_state(self) -> None:
        self._load_positions_from_db()
        self._load_account_state_from_db()

    def _load_positions_from_db(self) -> None:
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
            rows = self.ch_client.execute(
                query,
                {"env": self.config.env.env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("Failed to load previous positions", error=str(exc))
            return

        count = 0
        for row in rows:
            symbol = row[0]
            quantity = _safe_int(row[1])
            position = Position(
                symbol=symbol,
                quantity=quantity,
                avg_cost=_safe_float(row[2]),
                market_value=_safe_float(row[3]),
                unrealized_pnl=_safe_float(row[4]),
                realized_pnl=_safe_float(row[5]),
                strategy=str(row[6]) if row[6] else "default",
                account_id=str(row[7]) if len(row) > 7 and row[7] else self.account_id,
                user_id=str(row[8]) if len(row) > 8 and row[8] else self.user_id,
            )
            if quantity != 0:
                self.positions[symbol] = position
                count += 1
        if count:
            logger.info("Restored positions from snapshot", count=count)

    def _load_account_state_from_db(self) -> None:
        query = """
        SELECT cash_balance, total_equity, total_pnl
        FROM trading.account_snapshot
        WHERE env = %(env)s
          AND account_id = %(account_id)s
          AND timestamp = (
              SELECT max(timestamp)
              FROM trading.account_snapshot
              WHERE env = %(env)s AND account_id = %(account_id)s
          )
        LIMIT 1
        """

        try:
            rows = self.ch_client.execute(
                query,
                {"env": self.config.env.env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - defensive
            logger.warning("Failed to load account snapshot", error=str(exc))
            return

        if rows:
            cash, equity, total_pnl = rows[0]
            self.cash_balance = _safe_float(cash, self.initial_equity)
            self.total_equity = _safe_float(equity, self.cash_balance)
            self.total_pnl = _safe_float(total_pnl, 0.0)
            logger.info("Restored account state", cash_balance=self.cash_balance)

    # ----- order persistence helpers -----

    def _merge_order_state(self, envelope: MessageEnvelope) -> Optional[Dict[str, Any]]:
        payload = envelope.payload or {}
        client_oid = payload.get("client_oid")
        if not client_oid:
            logger.debug("Order payload missing client_oid", trace_id=envelope.trace_id)
            return None

        record = dict(self.orders_state.get(client_oid, {}))
        record["client_oid"] = client_oid
        record["broker_oid"] = payload.get("broker_oid") or record.get("broker_oid") or ""
        record["symbol"] = payload.get("symbol") or record.get("symbol") or ""

        side = payload.get("side") or record.get("side") or ""
        record["side"] = side.lower() if side else side

        order_type = payload.get("order_type") or record.get("order_type") or ""
        record["order_type"] = order_type.lower() if order_type else order_type

        quantity = payload.get("quantity")
        record["quantity"] = _safe_int(quantity, record.get("quantity", 0))

        price = payload.get("price")
        if price is None:
            price = record.get("price", 0.0)
        record["price"] = _safe_float(price, 0.0)

        status = payload.get("status") or record.get("status") or "pending"
        record["status"] = status.lower()

        record["strategy"] = payload.get("strategy") or record.get("strategy") or "default"
        record["signal_id"] = payload.get("signal_id") or record.get("signal_id") or ""

        account_id = payload.get("account_id") or record.get("account_id") or self.account_id
        user_id = payload.get("user_id") or record.get("user_id") or self.user_id
        self.account_id = account_id
        self.user_id = user_id
        record["account_id"] = account_id
        record["user_id"] = user_id

        create_time_val = payload.get("create_time")
        if create_time_val is not None:
            record["create_time"] = _parse_datetime(create_time_val, envelope.event_time)
        else:
            record["create_time"] = record.get("create_time", envelope.event_time)

        update_time_val = payload.get("update_time") or payload.get("create_time")
        if update_time_val is not None:
            record["update_time"] = _parse_datetime(update_time_val, envelope.event_time)
        else:
            record["update_time"] = envelope.event_time

        record["env"] = envelope.env
        record["trace_id"] = envelope.trace_id

        self.orders_state[client_oid] = record
        return record

    def _insert_order_row(self, record: Dict[str, Any]) -> None:
        row = (
            record.get("client_oid"),
            record.get("broker_oid"),
            record.get("symbol"),
            record.get("side"),
            record.get("order_type"),
            _safe_int(record.get("quantity")),
            _safe_float(record.get("price")),
            record.get("status"),
            record.get("strategy"),
            record.get("signal_id"),
            record.get("account_id"),
            record.get("user_id"),
            record.get("create_time"),
            record.get("update_time"),
            record.get("env"),
            record.get("trace_id"),
        )

        self._insert_rows("trading.orders_unified_core", self.ORDER_COLUMNS, [row])

    # ----- fill persistence helpers -----

    def _build_fill_record(self, envelope: MessageEnvelope) -> Optional[Dict[str, Any]]:
        payload = envelope.payload or {}
        client_oid = payload.get("client_oid")
        if not client_oid:
            logger.debug("Fill payload missing client_oid", trace_id=envelope.trace_id)
            return None

        order = self.orders_state.get(client_oid, {})

        symbol = payload.get("symbol") or order.get("symbol") or ""
        side = payload.get("side") or order.get("side") or ""
        fill_price = payload.get("fill_price", payload.get("price"))
        fill_quantity = payload.get("fill_quantity", payload.get("quantity"))

        fill_time = _parse_datetime(payload.get("fill_time"), envelope.event_time)
        strategy = payload.get("strategy") or order.get("strategy") or "default"
        account_id = payload.get("account_id") or order.get("account_id") or self.account_id
        user_id = payload.get("user_id") or order.get("user_id") or self.user_id
        self.account_id = account_id
        self.user_id = user_id

        return {
            "fill_id": payload.get("fill_id")
            or f"FILL_{fill_time.strftime('%Y%m%d%H%M%S%f')}_{client_oid}",
            "client_oid": client_oid,
            "broker_oid": payload.get("broker_oid") or order.get("broker_oid") or "",
            "symbol": symbol,
            "side": side.lower() if side else side,
            "fill_price": _safe_float(fill_price, 0.0),
            "fill_quantity": _safe_int(fill_quantity, 0),
            "commission": _safe_float(payload.get("commission"), 0.0),
            "fill_time": fill_time,
            "strategy": strategy,
            "account_id": account_id,
            "user_id": user_id,
            "env": envelope.env,
            "trace_id": envelope.trace_id,
        }

    def _insert_fill_row(self, record: Dict[str, Any]) -> None:
        if record["fill_quantity"] <= 0:
            return

        if record["fill_price"] <= 0:
            logger.debug("Skip fill insert due to zero price", 
                        client_oid=record.get("client_oid"), 
                        price=record["fill_price"])
            return

        row = (
            record.get("fill_id"),
            record.get("client_oid"),
            record.get("broker_oid"),
            record.get("symbol"),
            record.get("side"),
            _safe_float(record.get("fill_price")),
            _safe_int(record.get("fill_quantity")),
            _safe_float(record.get("commission")),
            record.get("fill_time"),
            record.get("strategy"),
            record.get("account_id"),
            record.get("user_id"),
            record.get("env"),
            record.get("trace_id"),
        )

        self._insert_rows("trading.fills_core", self.FILL_COLUMNS, [row])

    def _build_risk_event_record(self, envelope: MessageEnvelope) -> Optional[Dict[str, Any]]:
        payload = envelope.payload or {}

        event_id = payload.get("event_id") or envelope.trace_id
        if not event_id:
            event_id = f"RISK_{envelope.event_time.strftime('%Y%m%d%H%M%S%f')}"

        event_time = _parse_datetime(payload.get("event_time"), envelope.event_time)
        signal_time = _parse_datetime(payload.get("signal_timestamp"), event_time)

        context_data = payload.get("context") or {}
        if not isinstance(context_data, dict):
            context_data = {"raw": context_data}

        raw_reason_code = payload.get("reason_code") or payload.get("reason") or "unknown"
        reason_code = normalize_reason_code(str(raw_reason_code))
        reason_display = translate_reason_code(reason_code, original_text=payload.get("reason_display") or payload.get("reason") or str(raw_reason_code))

        original_reason = payload.get("reason")
        if original_reason and "reason_raw" not in context_data:
            context_data["reason_raw"] = original_reason
        if "reason_display" not in context_data:
            context_data["reason_display"] = reason_display

        order_quantity = _safe_int(payload.get("order_quantity"), 0)
        notional = _safe_float(payload.get("notional"), 0.0)

        signal_strength = _safe_float(payload.get("signal_strength"), 0.0)
        target_position = _safe_float(payload.get("target_position"), 0.0)

        account_id = payload.get("account_id") or self.account_id
        user_id = payload.get("user_id") or self.user_id
        self.account_id = account_id
        self.user_id = user_id

        return {
            "event_id": event_id,
            "event_time": event_time,
            "symbol": payload.get("symbol", ""),
            "strategy": payload.get("strategy", "default"),
            "side": (payload.get("side") or "").lower(),
            "order_quantity": order_quantity,
            "notional": notional,
            "reason_code": reason_code,
            "reason": reason_display,
            "context": json.dumps(context_data, ensure_ascii=False, default=str),
            "signal_id": payload.get("signal_id", ""),
            "signal_strength": signal_strength,
            "target_position": target_position,
            "signal_time": signal_time,
            "account_id": account_id,
            "user_id": user_id,
            "env": envelope.env,
            "trace_id": envelope.trace_id or event_id,
        }

    def _insert_risk_event_row(self, record: Dict[str, Any]) -> None:
        row = (
            record.get("event_id"),
            record.get("event_time"),
            record.get("symbol"),
            record.get("strategy"),
            record.get("side"),
            _safe_int(record.get("order_quantity")),
            _safe_float(record.get("notional")),
            record.get("reason_code"),
            record.get("reason"),
            record.get("context"),
            record.get("signal_id"),
            _safe_float(record.get("signal_strength")),
            _safe_float(record.get("target_position")),
            record.get("signal_time"),
            record.get("account_id"),
            record.get("user_id"),
            record.get("env"),
            record.get("trace_id"),
        )

        self._insert_rows("trading.risk_events", self.RISK_COLUMNS, [row])

    def _update_order_from_fill(self, fill_record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        client_oid = fill_record["client_oid"]
        order = dict(self.orders_state.get(client_oid, {}))
        order["client_oid"] = client_oid
        order["broker_oid"] = fill_record.get("broker_oid") or order.get("broker_oid") or ""
        order["symbol"] = fill_record.get("symbol") or order.get("symbol") or ""
        order["side"] = fill_record.get("side") or order.get("side") or ""
        order["quantity"] = max(order.get("quantity", 0), fill_record.get("fill_quantity", 0))
        order["price"] = order.get("price", fill_record.get("fill_price", 0.0))
        order["status"] = "filled"
        order["strategy"] = fill_record.get("strategy") or order.get("strategy") or "default"
        order["update_time"] = fill_record.get("fill_time")
        order.setdefault("create_time", fill_record.get("fill_time"))
        order["env"] = fill_record.get("env", self.config.env.env)
        order["trace_id"] = fill_record.get("trace_id", "")
        account_id = fill_record.get("account_id") or order.get("account_id") or self.account_id
        user_id = fill_record.get("user_id") or order.get("user_id") or self.user_id
        self.account_id = account_id
        self.user_id = user_id
        order["account_id"] = account_id
        order["user_id"] = user_id

        self.orders_state[client_oid] = order
        return order

    # ----- portfolio & snapshots -----

    def _apply_fill_to_portfolio(self, fill_record: Dict[str, Any]) -> float:
        quantity = fill_record["fill_quantity"]
        if quantity <= 0:
            return 0.0

        symbol = fill_record["symbol"]
        strategy = fill_record.get("strategy") or "default"
        side = fill_record.get("side") or "buy"
        price = _safe_float(fill_record.get("fill_price"), 0.0)
        commission = _safe_float(fill_record.get("commission"), 0.0)

        position = self.positions.get(symbol)
        if not position:
            position = Position.empty(
                symbol,
                strategy=strategy,
                account_id=self.account_id,
                user_id=self.user_id,
            )
        else:
            if not position.account_id:
                position.account_id = self.account_id
            if not position.user_id:
                position.user_id = self.user_id
        position.strategy = strategy

        realized = position.apply_fill(side, quantity, price, commission)

        if position.quantity == 0:
            snapshot = position.snapshot(strategy=strategy, env=self.config.env.env)
            self._closed_position_records.append(snapshot)
            self.positions.pop(symbol, None)
        else:
            self.positions[symbol] = position

        notional = price * quantity
        if side == "buy":
            self.cash_balance -= notional + commission
        else:
            self.cash_balance += notional - commission

        return realized

    def _persist_positions_snapshot(self, timestamp: datetime) -> None:
        rows: List[Tuple[Any, ...]] = []

        for position in self.positions.values():
            snapshot = position.snapshot(
                strategy=position.strategy or "default",
                env=self.config.env.env,
                timestamp=timestamp,
            )
            rows.append(
                (
                    snapshot["timestamp"],
                    snapshot["symbol"],
                    snapshot["quantity"],
                    snapshot["avg_cost"],
                    snapshot["market_value"],
                    snapshot["unrealized_pnl"],
                    snapshot["realized_pnl"],
                    snapshot["total_pnl"],
                    snapshot["strategy"],
                    snapshot["account_id"],
                    snapshot["user_id"],
                    snapshot["env"],
                )
            )

        if self._closed_position_records:
            for snapshot in self._closed_position_records:
                rows.append(
                    (
                        timestamp,
                        snapshot["symbol"],
                        snapshot["quantity"],
                        snapshot["avg_cost"],
                        snapshot["market_value"],
                        snapshot["unrealized_pnl"],
                        snapshot["realized_pnl"],
                        snapshot["total_pnl"],
                        snapshot["strategy"],
                        snapshot["account_id"],
                        snapshot["user_id"],
                        snapshot["env"],
                    )
                )
            self._closed_position_records.clear()

        if not rows:
            self.last_snapshot_time = timestamp
            return

        self._insert_rows("trading.positions_snapshot", self.POSITION_COLUMNS, rows)
        self.last_snapshot_time = timestamp

    def _persist_account_snapshot(self, timestamp: datetime) -> None:
        exposure = sum(position.market_value for position in self.positions.values())
        unrealized = sum(position.unrealized_pnl for position in self.positions.values())
        total_equity = self.cash_balance + exposure
        total_pnl = total_equity - self.initial_equity

        self.total_equity = total_equity
        self.total_pnl = total_pnl

        row = (
            timestamp,
            float(self.cash_balance),
            float(total_equity),
            float(self.cash_balance),  # buying power ~= cash for现价全额账户
            0.0,  # margin_used 暂无保证金模型
            float(total_pnl),  # daily_pnl 简化为总盈亏
            float(total_pnl),
            self.account_id,
            self.user_id,
            self.config.env.env,
        )

        self._insert_rows("trading.account_snapshot", self.ACCOUNT_COLUMNS, [row])

    async def _publish_position_updates(self, timestamp: datetime) -> None:
        """发布持仓更新到Kafka"""
        try:
            positions_topic = self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type='positions'
            )
            
            for symbol, position in self.positions.items():
                if position.quantity != 0:  # 只发布非零持仓
                    position_update = {
                        "timestamp": timestamp.isoformat(),
                        "symbol": symbol,
                        "quantity": float(position.quantity),
                        "avg_cost": float(position.avg_cost),
                        "market_value": float(position.market_value),
                        "unrealized_pnl": float(position.unrealized_pnl),
                        "realized_pnl": float(position.realized_pnl),
                        "strategy": position.strategy,
                        "account_id": self.account_id,
                        "user_id": self.user_id,
                        "env": self.config.env.env,
                    }
                    
                    await self.producer.send_message(
                        topic=positions_topic,
                        payload=position_update,
                        key=symbol,
                        source="order_persistence_service"
                    )
                    
            logger.debug("持仓更新已发布到Kafka", 
                        topic=positions_topic, 
                        count=len([p for p in self.positions.values() if p.quantity != 0]))
                        
        except Exception as e:
            logger.error("发布持仓更新失败", error=str(e))

    async def _publish_account_update(self, timestamp: datetime) -> None:
        """发布账户更新到Kafka"""
        try:
            account_topic = self.config.kafka_topics.format(
                env=self.config.env.env,
                topic_type='account'
            )
            
            account_update = {
                "timestamp": timestamp.isoformat(),
                "cash_balance": float(self.cash_balance),
                "total_equity": float(self.total_equity),
                "buying_power": float(self.cash_balance),
                "margin_used": 0.0,
                "daily_pnl": float(self.total_pnl),
                "total_pnl": float(self.total_pnl),
                "account_id": self.account_id,
                "user_id": self.user_id,
                "env": self.config.env.env,
            }
            
            await self.producer.send_message(
                topic=account_topic,
                payload=account_update,
                key=self.account_id,
                source="order_persistence_service"
            )
            
            logger.debug("账户更新已发布到Kafka", 
                        topic=account_topic,
                        cash_balance=self.cash_balance,
                        total_equity=self.total_equity,
                        total_pnl=self.total_pnl)
                        
        except Exception as e:
            logger.error("发布账户更新失败", error=str(e))

    def _flush_snapshots_now(self) -> None:
        now = datetime.now(timezone.utc)
        self._persist_positions_snapshot(now)
        self._persist_account_snapshot(now)

    # ----- low-level ClickHouse helper -----

    def _insert_rows(
        self,
        table: str,
        columns: Sequence[str],
        rows: Sequence[Tuple[Any, ...]],
    ) -> None:
        if not rows:
            return
        try:
            self.ch_client.insert(table, list(rows), column_names=list(columns))
        except Exception as exc:  # pragma: no cover - defensive
            self.last_error = str(exc)
            logger.error("Failed to insert rows", table=table, error=str(exc))
            raise

    # ----- health endpoint -----

    def _health_status(self) -> Dict[str, Any]:
        status = "healthy" if self.running else "starting"
        if self.last_error:
            status = "warning"

        return {
            "service": "order_persistence",
            "status": status,
            "orders_tracked": len(self.orders_state),
            "open_positions": len(self.positions),
            "cash_balance": round(self.cash_balance, 2),
            "total_equity": round(self.total_equity, 2),
            "last_order_event": self._format_dt(self.last_order_event),
            "last_fill_event": self._format_dt(self.last_fill_event),
            "last_risk_event": self._format_dt(self.last_risk_event),
            "last_snapshot_time": self._format_dt(self.last_snapshot_time),
            "last_error": self.last_error,
        }

    @staticmethod
    def _format_dt(value: Optional[datetime]) -> Optional[str]:
        if not value:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()


async def main() -> None:
    parser = argparse.ArgumentParser(description="Order persistence service")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8006,
        help="HTTP port for health checks (default: 8006)",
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
    config.service.name = "order_persistence"
    config.service.log_level = log_level

    metrics_port = args.metrics_port or (args.port + 1000)
    observability = setup_observability(
        service_name=config.service.name,
        environment=config.env.env,
        log_level=log_level,
        metrics_port=metrics_port,
        slo_config=SLOConfig(
            max_end_to_end_latency_seconds=2.0,
            max_consumer_lag_records=10,
        ),
    )

    service: Optional[OrderPersistenceService] = None

    try:
        service = OrderPersistenceService(
            config,
            port=args.port,
            observability=observability,
        )
        await service.start()

        logger.info(
            "Order persistence service running",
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
        logger.info("Shutting down order persistence service...")
    except Exception as exc:  # pragma: no cover - defensive
        if service:
            service.last_error = str(exc)
        logger.error("Order persistence service error", error=str(exc), exc_info=True)
    finally:
        if service:
            await service.stop()


if __name__ == "__main__":  # pragma: no cover - CLI entry point
    asyncio.run(main())
