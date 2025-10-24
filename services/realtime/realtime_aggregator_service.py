"""Realtime Aggregator service.

The service bridges Kafka market/signals/orders/fills topics into Redis hot
state, ClickHouse detail tables and a WebSocket channel for the GUI.
"""
from __future__ import annotations

import argparse
import asyncio
import os
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import orjson
import structlog
from aiohttp import ClientSession, WSMsgType, web

from configs.base import MessageEnvelope, TradingConfig
from infrastructure.clickhouse.client import create_client
from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.redis import create_redis_pool
from monitoring import Observability, SLOConfig, setup_observability
from services.common import Position

logger = structlog.get_logger()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _json_dumps(data: Any) -> str:
    return orjson.dumps(data).decode("utf-8")


class RealTimeAggregatorService:
    """Consume realtime topics and project them into hot caches."""

    TERMINAL_ORDER_STATES: Sequence[str] = (
        "filled",
        "cancelled",
        "canceled",
        "rejected",
    )

    CLICKHOUSE_TABLES: Dict[str, Tuple[str, Sequence[str]]] = {
        "market": (
            "trading.realtime_ticks_core",
            ("symbol", "timestamp", "price", "volume", "source", "env", "trace_id"),
        ),
        "signals": (
            "trading.realtime_signals_core",
            (
                "strategy",
                "symbol",
                "timestamp",
                "signal_type",
                "signal_strength",
                "target_position",
                "model_version",
                "score",
                "env",
                "trace_id",
            ),
        ),
        "orders": (
            "trading.realtime_orders_core",
            (
                "client_oid",
                "symbol",
                "status",
                "side",
                "quantity",
                "price",
                "update_time",
                "strategy",
                "env",
                "trace_id",
            ),
        ),
        "fills": (
            "trading.realtime_fills_core",
            (
                "fill_id",
                "client_oid",
                "symbol",
                "side",
                "fill_price",
                "fill_quantity",
                "commission",
                "fill_time",
                "strategy",
                "env",
                "trace_id",
            ),
        ),
        "positions": (
            "trading.realtime_positions_min",
            (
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
            ),
        ),
    }

    def __init__(
        self,
        config: TradingConfig,
        port: int = 8008,
        *,
        websocket_path: str = "/ws",
        flush_interval: float = 1.0,
        observability: Optional[Observability] = None,
    ) -> None:
        self.config = config
        self.port = port
        self.websocket_path = websocket_path
        self.flush_interval = flush_interval
        self.observability = observability

        self.market_topic = self.config.kafka_topics.market.format(env=self.config.env.env)
        self.signal_topics = self._load_signal_topics()
        self.order_topic = self.config.kafka_topics.orders.format(env=self.config.env.env)
        self.fill_topic = self.config.kafka_topics.fills.format(env=self.config.env.env)

        common_client_kwargs = dict(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_http_port,
            database=config.env.clickhouse_database,
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password,
        )
        self.ch_client = create_client(**common_client_kwargs)

        self.redis = None

        self.market_consumer: Optional[AsyncConsumer] = None
        self.signal_consumer: Optional[AsyncConsumer] = None
        self.order_consumer: Optional[AsyncConsumer] = None
        self.fill_consumer: Optional[AsyncConsumer] = None

        self.positions: Dict[str, Position] = {}
        self.last_prices: Dict[str, Dict[str, Any]] = {}
        self.pending_orders: Dict[str, Dict[str, Any]] = {}
        self.latest_signals: Dict[str, Dict[str, Any]] = {}
        self.pnl_snapshot: Dict[str, Any] = {
            "timestamp": None,
            "realized": 0.0,
            "unrealized": 0.0,
            "total": 0.0,
        }

        self._buffers: Dict[str, List[Dict[str, Any]]] = {
            name: [] for name in self.CLICKHOUSE_TABLES
        }
        self._state_lock = asyncio.Lock()
        self._broadcast_queue: asyncio.Queue[Dict[str, Any]] = asyncio.Queue()
        self._ws_clients: set[web.WebSocketResponse] = set()

        self._http_app = web.Application()
        self._http_app.add_routes(
            [
                web.get("/health", self._handle_health),
                web.get(self.websocket_path, self._handle_ws),
            ]
        )
        self._http_runner: Optional[web.AppRunner] = None
        self._http_site: Optional[web.TCPSite] = None

        self.running = False
        self.last_error: Optional[str] = None
        self.last_market_event: Optional[datetime] = None
        self.last_signal_event: Optional[datetime] = None
        self.last_order_event: Optional[datetime] = None
        self.last_fill_event: Optional[datetime] = None

        self.account_id = os.getenv("TRADING_ACCOUNT_ID") or config.env.default_account_id
        self.user_id = os.getenv("TRADING_USER_ID") or config.env.default_user_id

        self._broadcast_task: Optional[asyncio.Task] = None
        self._flush_task: Optional[asyncio.Task] = None
        self._alert_task: Optional[asyncio.Task] = None

        self.pnl_alert_threshold = _safe_float(
            os.getenv("TRADING_ALERT_PNL_THRESHOLD"),
            default=-5000.0,
        )
        self.alert_cooldown = int(os.getenv("TRADING_ALERT_COOLDOWN_SECONDS", "300"))
        self.alert_window = int(os.getenv("TRADING_ALERT_WINDOW_SECONDS", "60"))
        self.lark_webhook = os.getenv("TRADING_ALERT_LARK_WEBHOOK")
        self.wechat_webhook = os.getenv("TRADING_ALERT_WECHAT_WEBHOOK")
        self._last_alert_sent: Optional[datetime] = None

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        logger.info(
            "Starting realtime aggregator",
            market_topic=self.market_topic,
            signal_topics=self.signal_topics,
            order_topic=self.order_topic,
            fill_topic=self.fill_topic,
        )

        await asyncio.to_thread(self.ch_client.connect)
        self.redis = await create_redis_pool(
            host=self.config.env.redis_host,
            port=self.config.env.redis_port,
            db=self.config.env.redis_db,
            password=(self.config.env.redis_password or None),
            ssl=self.config.env.redis_ssl,
        )

        self.market_consumer = AsyncConsumer(
            self.config,
            [self.market_topic],
            "realtime_aggregator.market",
            self._handle_market_event,
            observability=self.observability,
        )
        self.signal_consumer = AsyncConsumer(
            self.config,
            self.signal_topics,
            "realtime_aggregator.signals",
            self._handle_signal_event,
            observability=self.observability,
        )
        self.order_consumer = AsyncConsumer(
            self.config,
            [self.order_topic],
            "realtime_aggregator.orders",
            self._handle_order_event,
            observability=self.observability,
        )
        self.fill_consumer = AsyncConsumer(
            self.config,
            [self.fill_topic],
            "realtime_aggregator.fills",
            self._handle_fill_event,
            observability=self.observability,
        )

        await self.market_consumer.start()
        if self.signal_topics:
            await self.signal_consumer.start()
        await self.order_consumer.start()
        await self.fill_consumer.start()

        self._http_runner = web.AppRunner(self._http_app)
        await self._http_runner.setup()
        self._http_site = web.TCPSite(self._http_runner, "0.0.0.0", self.port)
        await self._http_site.start()

        self.running = True
        self._broadcast_task = asyncio.create_task(self._broadcast_loop())
        self._flush_task = asyncio.create_task(self._flush_loop())
        self._alert_task = asyncio.create_task(self._alert_loop())

        logger.info(
            "Realtime aggregator started",
            port=self.port,
            ws_endpoint=f"http://localhost:{self.port}{self.websocket_path}",
        )

    async def stop(self) -> None:
        self.running = False
        for task in (self._broadcast_task, self._flush_task, self._alert_task):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass

        for consumer in (
            self.market_consumer,
            self.signal_consumer,
            self.order_consumer,
            self.fill_consumer,
        ):
            if consumer:
                await consumer.stop()

        if self._http_site:
            await self._http_site.stop()
            self._http_site = None
        if self._http_runner:
            await self._http_runner.cleanup()
            self._http_runner = None

        await self._flush_buffers()

        if self.redis:
            await self.redis.close()
            self.redis = None

        await asyncio.to_thread(self.ch_client.disconnect)
        logger.info("Realtime aggregator stopped")

    # ------------------------------------------------------------------
    # Kafka handlers
    # ------------------------------------------------------------------
    async def _handle_market_event(self, envelope: MessageEnvelope) -> None:
        payload = envelope.payload or {}
        bars = payload.get("bars")
        if not isinstance(bars, list):
            return

        now = _utc_now()
        redis_updates: List[Tuple[str, Dict[str, Any]]] = []
        broadcast_payload: List[Dict[str, Any]] = []
        position_updates: List[str] = []
        buffer_rows: List[Dict[str, Any]] = []

        async with self._state_lock:
            for bar in bars:
                symbol = str(bar.get("symbol") or "").upper()
                price = _safe_float(bar.get("close"))
                if not symbol or price <= 0:
                    continue

                volume = _safe_int(bar.get("volume"))
                timestamp = bar.get("timestamp") or envelope.event_time.isoformat()
                price_payload = {
                    "symbol": symbol,
                    "price": price,
                    "timestamp": timestamp,
                    "volume": volume,
                    "vwap": _safe_float(bar.get("vwap")),
                }
                self.last_prices[symbol] = price_payload
                self._mark_position(symbol, price)
                redis_updates.append((symbol, price_payload))
                broadcast_payload.append(price_payload)

                buffer_rows.append(
                    {
                        "symbol": symbol,
                        "timestamp": timestamp,
                        "price": price,
                        "volume": volume,
                        "source": envelope.source,
                        "env": envelope.env,
                        "trace_id": envelope.trace_id,
                    }
                )
                if symbol in self.positions:
                    position_updates.append(symbol)

            self._update_pnl_locked()
            self.last_market_event = now

        await self._redis_hset_many("rt:last_price", redis_updates)
        if position_updates:
            await self._sync_positions_to_redis(position_updates)
            await self._redis_set_json("rt:pnl_rt", self.pnl_snapshot)
        if broadcast_payload:
            await self._broadcast(
                {
                    "type": "prices",
                    "data": broadcast_payload,
                    "pnl": self.pnl_snapshot,
                }
            )
        if buffer_rows:
            self._buffers["market"].extend(buffer_rows)

    async def _handle_signal_event(self, envelope: MessageEnvelope) -> None:
        payload = envelope.payload
        if payload is None:
            return

        signals: Iterable[Dict[str, Any]]
        if isinstance(payload, list):
            signals = payload
        else:
            signals = [payload]

        updates: List[Tuple[str, Dict[str, Any]]] = []
        broadcast_payload: List[Dict[str, Any]] = []
        buffer_rows: List[Dict[str, Any]] = []

        async with self._state_lock:
            for signal in signals:
                symbol = str(signal.get("symbol") or "").upper()
                strategy = signal.get("strategy") or "default"
                if not symbol:
                    continue
                key = f"{strategy}:{symbol}"
                timestamp = signal.get("timestamp") or envelope.event_time.isoformat()
                view = {
                    "strategy": strategy,
                    "symbol": symbol,
                    "signal_type": signal.get("signal_type"),
                    "signal_strength": _safe_float(signal.get("signal_strength")),
                    "target_position": _safe_float(signal.get("target_position")),
                    "timestamp": timestamp,
                    "score": _safe_float(signal.get("score")),
                }
                self.latest_signals[key] = view
                updates.append((key, view))
                broadcast_payload.append(view)
                buffer_rows.append(
                    {
                        "strategy": strategy,
                        "symbol": symbol,
                        "timestamp": timestamp,
                        "signal_type": signal.get("signal_type"),
                        "signal_strength": _safe_float(signal.get("signal_strength")),
                        "target_position": _safe_float(signal.get("target_position")),
                        "model_version": signal.get("model_version"),
                        "score": _safe_float(signal.get("score")),
                        "env": envelope.env,
                        "trace_id": envelope.trace_id,
                    }
                )
            self.last_signal_event = _utc_now()

        if updates:
            await self._redis_hset_many("rt:signals", updates)
            await self._broadcast({"type": "signals", "data": broadcast_payload})
            self._buffers["signals"].extend(buffer_rows)

    async def _handle_order_event(self, envelope: MessageEnvelope) -> None:
        payload = envelope.payload or {}
        client_oid = payload.get("client_oid")
        if not client_oid:
            return

        status = str(payload.get("status") or "pending").lower()
        order_view: Optional[Dict[str, Any]] = None

        async with self._state_lock:
            if status in self.TERMINAL_ORDER_STATES:
                self.pending_orders.pop(client_oid, None)
            else:
                order_view = {
                    "client_oid": client_oid,
                    "symbol": payload.get("symbol"),
                    "status": status,
                    "side": payload.get("side"),
                    "quantity": _safe_int(payload.get("quantity")),
                    "price": _safe_float(payload.get("price")),
                    "update_time": payload.get("update_time") or envelope.event_time.isoformat(),
                    "strategy": payload.get("strategy"),
                }
                self.pending_orders[client_oid] = order_view
            self.last_order_event = _utc_now()
            pending_snapshot = list(self.pending_orders.values())

        await self._redis_set_json(
            "rt:pending",
            {
                "orders": pending_snapshot,
                "updated_at": _utc_now().isoformat(),
            },
        )
        if order_view:
            await self._broadcast({"type": "orders", "data": [order_view]})

        self._buffers["orders"].append(
            {
                "client_oid": client_oid,
                "symbol": payload.get("symbol"),
                "status": status,
                "side": payload.get("side"),
                "quantity": _safe_int(payload.get("quantity")),
                "price": _safe_float(payload.get("price")),
                "update_time": payload.get("update_time") or envelope.event_time.isoformat(),
                "strategy": payload.get("strategy"),
                "env": envelope.env,
                "trace_id": envelope.trace_id,
            }
        )

    async def _handle_fill_event(self, envelope: MessageEnvelope) -> None:
        payload = envelope.payload or {}
        symbol = str(payload.get("symbol") or "").upper()
        if not symbol:
            return
        quantity = _safe_int(payload.get("fill_quantity"))
        price = _safe_float(payload.get("fill_price"))
        if quantity <= 0 or price <= 0:
            return

        commission = _safe_float(payload.get("commission"))
        side = str(payload.get("side") or "").lower()
        position_payload: Optional[Dict[str, Any]] = None
        pnl_snapshot: Optional[Dict[str, Any]] = None
        pending_snapshot: Optional[List[Dict[str, Any]]] = None

        async with self._state_lock:
            position = self.positions.get(symbol)
            if not position:
                position = Position.empty(
                    symbol,
                    strategy=payload.get("strategy", "default"),
                    account_id=self.account_id,
                    user_id=self.user_id,
                )
                self.positions[symbol] = position

            position.apply_fill(side, quantity, price, commission)
            self._mark_position(symbol, price)
            pnl_snapshot = self._update_pnl_locked()
            position_payload = self._position_payload(position)

            client_oid = payload.get("client_oid")
            if client_oid:
                self.pending_orders.pop(client_oid, None)
            pending_snapshot = list(self.pending_orders.values())
            self.last_fill_event = _utc_now()

        if position_payload:
            await self._redis_hset_many("rt:positions", [(symbol, position_payload)])
        if pnl_snapshot:
            await self._redis_set_json("rt:pnl_rt", pnl_snapshot)
        if pending_snapshot is not None:
            await self._redis_set_json(
                "rt:pending",
                {
                    "orders": pending_snapshot,
                    "updated_at": _utc_now().isoformat(),
                },
            )
        if position_payload:
            await self._broadcast(
                {
                    "type": "positions",
                    "data": [position_payload],
                    "pnl": pnl_snapshot,
                }
            )

        self._buffers["fills"].append(
            {
                "fill_id": payload.get("fill_id"),
                "client_oid": payload.get("client_oid"),
                "symbol": symbol,
                "side": side,
                "fill_price": price,
                "fill_quantity": quantity,
                "commission": commission,
                "fill_time": payload.get("fill_time") or envelope.event_time.isoformat(),
                "strategy": payload.get("strategy"),
                "env": envelope.env,
                "trace_id": envelope.trace_id,
            }
        )
        if position_payload:
            self._buffers["positions"].append(
                position.snapshot(
                    strategy=position.strategy,
                    env=envelope.env,
                    timestamp=_utc_now(),
                )
            )

    # ------------------------------------------------------------------
    # Background tasks
    # ------------------------------------------------------------------
    async def _broadcast_loop(self) -> None:
        try:
            while self.running:
                message = await self._broadcast_queue.get()
                if message is None:
                    break
                serialized = _json_dumps(message)
                for ws in list(self._ws_clients):
                    if ws.closed:
                        self._ws_clients.discard(ws)
                        continue
                    try:
                        await ws.send_str(serialized)
                    except Exception as exc:  # pragma: no cover - defensive logging
                        logger.warning("Failed to deliver WebSocket message", error=str(exc))
                        await ws.close()
                        self._ws_clients.discard(ws)
        except asyncio.CancelledError:
            pass

    async def _flush_loop(self) -> None:
        try:
            while self.running:
                await asyncio.sleep(self.flush_interval)
                await self._flush_buffers()
        except asyncio.CancelledError:
            pass

    async def _alert_loop(self) -> None:
        try:
            while self.running:
                await asyncio.sleep(self.alert_window)
                if self.pnl_snapshot["total"] >= self.pnl_alert_threshold:
                    continue
                now = _utc_now()
                if self._last_alert_sent and (now - self._last_alert_sent).total_seconds() < self.alert_cooldown:
                    continue
                message = (
                    f"🚨 Real-time PnL dropped to {self.pnl_snapshot['total']:.2f}"
                    f" (threshold {self.pnl_alert_threshold:.2f})"
                )
                await self._send_alert(message)
                self._last_alert_sent = now
        except asyncio.CancelledError:
            pass

    async def _flush_buffers(self) -> None:
        for name, buffer in self._buffers.items():
            if not buffer:
                continue
            table, columns = self.CLICKHOUSE_TABLES[name]
            rows = list(buffer)
            buffer.clear()
            try:
                await asyncio.to_thread(
                    self.ch_client.insert,
                    table,
                    rows,
                    column_names=list(columns),
                )
            except Exception as exc:  # pragma: no cover - defensive logging
                self.last_error = str(exc)
                logger.error(
                    "Failed to flush ClickHouse buffer",
                    table=table,
                    rows=len(rows),
                    error=str(exc),
                )
                buffer.extend(rows)

    # ------------------------------------------------------------------
    # Redis + broadcast helpers
    # ------------------------------------------------------------------
    async def _redis_hset_many(self, key: str, updates: Sequence[Tuple[str, Dict[str, Any]]]) -> None:
        if not updates or not self.redis:
            return
        try:
            async with self.redis.pipeline(transaction=False) as pipe:
                for field, value in updates:
                    pipe.hset(key, field, _json_dumps(value))
                await pipe.execute()
        except Exception as exc:
            logger.error("Failed to update Redis hash", key=key, error=str(exc))

    async def _redis_set_json(self, key: str, value: Dict[str, Any]) -> None:
        if not self.redis:
            return
        try:
            await self.redis.set(key, _json_dumps(value))
        except Exception as exc:
            logger.error("Failed to update Redis value", key=key, error=str(exc))

    async def _sync_positions_to_redis(self, symbols: Optional[Sequence[str]] = None) -> None:
        if symbols is None:
            items = list(self.positions.items())
        else:
            items = [(sym, self.positions[sym]) for sym in symbols if sym in self.positions]
        updates = [(symbol, self._position_payload(position)) for symbol, position in items]
        await self._redis_hset_many("rt:positions", updates)

    async def _broadcast(self, payload: Dict[str, Any]) -> None:
        if not self.running:
            return
        await self._broadcast_queue.put(payload)

    async def _send_alert(self, message: str) -> None:
        if not self.lark_webhook and not self.wechat_webhook:
            logger.warning("Alert webhook not configured", message=message)
            return

        json_payload = {"msg_type": "text", "content": {"text": message}}
        async with ClientSession() as session:
            for webhook in (self.lark_webhook, self.wechat_webhook):
                if not webhook:
                    continue
                try:
                    async with session.post(webhook, json=json_payload, timeout=5) as resp:
                        if resp.status >= 300:
                            logger.warning(
                                "Alert delivery failed",
                                status=resp.status,
                                body=await resp.text(),
                            )
                except Exception as exc:  # pragma: no cover - defensive logging
                    logger.error("Alert delivery error", error=str(exc))

    # ------------------------------------------------------------------
    # HTTP / websocket handlers
    # ------------------------------------------------------------------
    async def _handle_health(self, _: web.Request) -> web.Response:
        status = "healthy" if self.running else "starting"
        if self.last_error:
            status = "warning"
        payload = {
            "status": status,
            "redis": bool(self.redis),
            "last_market_event": self._format_dt(self.last_market_event),
            "last_signal_event": self._format_dt(self.last_signal_event),
            "last_order_event": self._format_dt(self.last_order_event),
            "last_fill_event": self._format_dt(self.last_fill_event),
            "buffers": {name: len(rows) for name, rows in self._buffers.items()},
        }
        http_status = 200 if status in {"healthy", "warning"} else 503
        return web.json_response(payload, status=http_status)

    async def _handle_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse(heartbeat=30)
        await ws.prepare(request)
        self._ws_clients.add(ws)
        try:
            snapshot = await self._snapshot()
            await ws.send_str(_json_dumps({"type": "snapshot", "data": snapshot}))
            async for msg in ws:
                if msg.type == WSMsgType.TEXT and msg.data.lower() == "ping":
                    await ws.send_str("pong")
                elif msg.type == WSMsgType.ERROR:
                    logger.warning("WebSocket error", error=str(ws.exception()))
        finally:
            self._ws_clients.discard(ws)
        return ws

    async def _snapshot(self) -> Dict[str, Any]:
        async with self._state_lock:
            return {
                "prices": list(self.last_prices.values()),
                "positions": [self._position_payload(p) for p in self.positions.values()],
                "signals": list(self.latest_signals.values()),
                "pending_orders": list(self.pending_orders.values()),
                "pnl": self.pnl_snapshot,
            }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _load_signal_topics(self) -> List[str]:
        strategies = []
        env_value = os.getenv("TRADING_SIGNAL_STRATEGIES")
        if env_value:
            strategies = [item.strip() for item in env_value.split(",") if item.strip()]
        if not strategies:
            strategies = [os.getenv("TRADING_STRATEGY", "momentum")]
        return [
            self.config.kafka_topics.signals.format(
                env=self.config.env.env,
                strategy=strategy,
            )
            for strategy in strategies
        ]

    def _mark_position(self, symbol: str, last_price: float) -> None:
        position = self.positions.get(symbol)
        if not position:
            return
        position.market_value = abs(position.quantity) * last_price
        if position.quantity != 0:
            position.unrealized_pnl = (last_price - position.avg_cost) * position.quantity
        else:
            position.unrealized_pnl = 0.0

    def _update_pnl_locked(self) -> Dict[str, Any]:
        realized = sum(position.realized_pnl for position in self.positions.values())
        unrealized = sum(position.unrealized_pnl for position in self.positions.values())
        snapshot = {
            "timestamp": _utc_now().isoformat(),
            "realized": float(realized),
            "unrealized": float(unrealized),
            "total": float(realized + unrealized),
        }
        self.pnl_snapshot = snapshot
        return snapshot

    def _position_payload(self, position: Position) -> Dict[str, Any]:
        return {
            "symbol": position.symbol,
            "quantity": int(position.quantity),
            "avg_cost": float(position.avg_cost),
            "market_value": float(position.market_value),
            "unrealized_pnl": float(position.unrealized_pnl),
            "realized_pnl": float(position.realized_pnl),
            "total_pnl": float(position.total_pnl),
            "strategy": position.strategy,
            "account_id": position.account_id,
            "user_id": position.user_id,
        }

    @staticmethod
    def _format_dt(value: Optional[datetime]) -> Optional[str]:
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat()


async def main() -> None:
    parser = argparse.ArgumentParser(description="Realtime aggregator service")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run in (default: dev)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8008,
        help="HTTP/WebSocket port (default: 8008)",
    )
    parser.add_argument(
        "--flush-interval",
        type=float,
        default=1.0,
        help="Flush interval for ClickHouse batches in seconds",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose logging",
    )

    args = parser.parse_args()
    log_level = "DEBUG" if args.verbose else "INFO"

    config = TradingConfig.load()
    config.env.env = args.env
    config.service.name = "realtime_aggregator"
    config.service.log_level = log_level

    observability = setup_observability(
        service_name=config.service.name,
        environment=config.env.env,
        log_level=log_level,
        metrics_port=int(os.getenv("TRADING_REALTIME_AGGREGATOR_METRICS_PORT", args.port + 1000)),
        slo_config=SLOConfig(
            max_end_to_end_latency_seconds=0.3,
            max_consumer_lag_records=5,
        ),
    )

    service: Optional[RealTimeAggregatorService] = None
    try:
        service = RealTimeAggregatorService(
            config,
            port=args.port,
            flush_interval=args.flush_interval,
            observability=observability,
        )
        await service.start()

        logger.info(
            "Realtime aggregator running",
            env=args.env,
            port=args.port,
            websocket=f"ws://localhost:{args.port}{service.websocket_path}",
        )
        if observability.metrics_endpoint:
            logger.info("Prometheus metrics", endpoint=observability.metrics_endpoint)

        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Stopping realtime aggregator...")
    except Exception as exc:
        logger.error("Realtime aggregator fatal error", error=str(exc), exc_info=True)
        if service:
            service.last_error = str(exc)
    finally:
        if service:
            await service.stop()


if __name__ == "__main__":  # pragma: no cover - CLI entry point
    asyncio.run(main())
