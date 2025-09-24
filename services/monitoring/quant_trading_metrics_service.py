#!/usr/bin/env python3
"""
量化交易业务监控服务
监控信号生成、订单执行、成交处理等核心业务指标
提供完整的量化交易系统可观测性
"""

import sys
import os
# 添加项目根目录到 Python 路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import asyncio
import json
import math
import os
import time
import aiohttp
from datetime import date, datetime, timedelta, timezone
import pytz
from collections import OrderedDict, defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

import structlog
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server
from configs.base import TradingConfig
from infrastructure.clickhouse.client import create_client
from monitoring.observability import setup_observability

logger = structlog.get_logger()


@dataclass
class ModelMetrics:
    """模型指标统计"""
    predictions_count: int = 0
    avg_score: float = 0.0
    avg_confidence: float = 0.0
    signal_distribution: Dict[str, int] = field(default_factory=dict)
    last_prediction_time: Optional[datetime] = None


@dataclass
class StrategyMetrics:
    """策略指标统计"""
    signals_generated: int = 0
    orders_placed: int = 0
    fills_received: int = 0
    pnl_realized: float = 0.0
    win_rate: float = 0.0
    avg_signal_strength: float = 0.0
    risk_blocks: int = 0


class QuantTradingMetricsService:
    """量化交易业务监控服务"""
    
    def __init__(self, service_name: str = "quant_trading_metrics", env: str = "dev", metrics_port: int = 9007):
        self.service_name = service_name
        self.env = env
        self.metrics_port = metrics_port

        # 运行时配置
        self.config = TradingConfig.load()
        self.config.env.env = env

        self.account_id = os.getenv("TRADING_ACCOUNT_ID") or self.config.env.default_account_id
        self.user_id = os.getenv("TRADING_USER_ID") or self.config.env.default_user_id

        self.kafka_bootstrap_servers = [
            server.strip()
            for server in self.config.env.kafka_bootstrap_servers.split(",")
            if server.strip()
        ]

        strategies = self.config.risk.strategy_whitelist or ["momentum"]
        # 去重并保持顺序
        seen: Set[str] = set()
        self.signal_topics: List[str] = []
        for strategy in strategies:
            topic = self.config.kafka_topics.format(
                env=env,
                topic_type="signals",
                strategy=strategy,
            )
            if topic not in seen:
                seen.add(topic)
                self.signal_topics.append(topic)

        self.topics = {
            "orders": self.config.kafka_topics.format(env=env, topic_type="orders"),
            "fills": self.config.kafka_topics.format(env=env, topic_type="fills"),
            "market_data": self.config.kafka_topics.format(env=env, topic_type="market"),
            "positions": self.config.kafka_topics.format(env=env, topic_type="positions"),
            "account": self.config.kafka_topics.format(env=env, topic_type="account"),
        }

        # ClickHouse 客户端（用于读取持久化指标）
        self.ch_client = create_client(
            host=self.config.env.clickhouse_host,
            port=self.config.env.clickhouse_http_port,
            database=self.config.env.clickhouse_database,
            username=self.config.env.clickhouse_user,
            password=self.config.env.clickhouse_password,
        )
        self.persistence_poll_interval = float(
            os.getenv("TRADING_METRICS_PERSISTENCE_POLL_INTERVAL", "30")
        )

        # 设置监控
        self.obs = setup_observability(
            service_name=service_name,
            environment=env,
            metrics_port=metrics_port,
            log_dir="logs"
        )

        # 初始化指标
        self._setup_prometheus_metrics()

        # 数据缓存
        self.model_metrics = defaultdict(ModelMetrics)
        self.strategy_metrics = defaultdict(StrategyMetrics)
        self.symbol_activity = defaultdict(lambda: defaultdict(int))

        # Prometheus 累计状态
        self._order_counter_totals: Dict[Tuple[str, str, str, str, str, str], int] = defaultdict(int)
        self._fill_counter_totals: Dict[Tuple[str, str, str, str], int] = defaultdict(int)
        self._position_gauge_labels: Set[Tuple[str, str, str, str]] = set()
        self._pnl_labels: Set[Tuple[str, str, str]] = set()

        # 时间序列数据
        self.signal_buffer = deque(maxlen=1000)
        self.order_buffer = deque(maxlen=1000)
        self.fill_buffer = deque(maxlen=1000)
        self.performance_buffer = deque(maxlen=100)

        self.latest_positions_snapshot: Dict[Tuple[str, str], Dict[str, float]] = {}
        self._exposure_ratio_labels: Set[Tuple[str, str, str]] = set()
        self._exposure_notional_labels: Set[Tuple[str, str, str]] = set()
        self._risk_exposure_labels: Set[Tuple[str, str, str]] = set()

        self._latest_cash_balance: float = 0.0
        self._latest_total_equity: float = 0.0
        self._drawdown_day: Optional[date] = None
        self._equity_peak_today: float = 0.0
        self._max_drawdown_today: float = 0.0

        self._order_event_tracker: OrderedDict[str, Set[str]] = OrderedDict()
        self._order_event_cache_limit = 10000

        # 服务健康检查
        self.service_health = {}
        self.services = {
            "clock": "http://localhost:8001/health",
            "qlib_online": "http://localhost:8003/health",
            "decision_engine": "http://localhost:8004/health",
            "tiger_adapter": "http://localhost:8005/health",
            "order_persistence": "http://localhost:8006/health",
        }

        self.consumers: Dict[str, AIOKafkaConsumer] = {}
        self._background_tasks: List[asyncio.Task] = []
        
    @staticmethod
    def _format_event_time_label(value: Any) -> str:
        """将各种时间输入格式化为可读的 "YYYY-MM-DD HH:MM:SS"（中国标准时间）。"""
        try:
            if isinstance(value, datetime):
                dt = value
            elif isinstance(value, (int, float)):
                dt = datetime.fromtimestamp(value, tz=timezone.utc)
            elif isinstance(value, str) and value:
                text = value.strip()
                if text.endswith('Z'):
                    text = text[:-1] + '+00:00'
                dt = datetime.fromisoformat(text)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
            else:
                dt = datetime.now(timezone.utc)
        except Exception:
            dt = datetime.now(timezone.utc)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt_cn = dt.astimezone(pytz.timezone("Asia/Shanghai"))
        return dt_cn.strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def _parse_timestamp(value: Any) -> Optional[datetime]:
        """将多种时间类型解析为UTC时区的datetime。"""

        if value is None:
            return None

        try:
            if isinstance(value, datetime):
                if value.tzinfo is None:
                    return value.replace(tzinfo=timezone.utc)
                return value.astimezone(timezone.utc)
            if isinstance(value, (int, float)):
                return datetime.fromtimestamp(float(value), tz=timezone.utc)
            if isinstance(value, str):
                text = value.strip()
                if not text:
                    return None
                if text.endswith('Z'):
                    text = text[:-1] + '+00:00'
                parsed = datetime.fromisoformat(text)
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                return parsed.astimezone(timezone.utc)
        except Exception:
            return None

        return None

    def _setup_prometheus_metrics(self):
        """设置Prometheus指标"""
        
        # === 信号相关指标 ===
        self.signals_total = Counter(
            'quant_signals_total',
            'Total trading signals generated',
            ['env', 'symbol', 'strategy', 'signal_type', 'model']
        )
        # 事件型：信号事件时间（用于按时间窗口筛选明细记录）
        self.signals_event_time = Gauge(
            'quant_signals_event_time',
            'Signal event time as epoch seconds',
            ['env', 'symbol', 'strategy', 'signal_type', 'model', 'score', 'signal_strength', 'target_position', 'trace_id']
        )
        
        self.signal_scores = Histogram(
            'quant_signal_scores',
            'Distribution of signal scores',
            ['env', 'symbol', 'strategy', 'model'],
            buckets=(-1.0, -0.5, -0.1, 0.0, 0.1, 0.5, 1.0, 2.0, 5.0)
        )
        
        self.signal_strength = Histogram(
            'quant_signal_strength',
            'Distribution of signal strength',
            ['env', 'symbol', 'strategy'],
            buckets=(0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.0)
        )
        
        # === 模型相关指标 ===
        self.model_predictions_total = Counter(
            'quant_model_predictions_total',
            'Total model predictions',
            ['env', 'model_name', 'model_version']
        )
        
        self.model_confidence = Gauge(
            'quant_model_confidence',
            'Current model confidence score',
            ['env', 'model_name', 'symbol']
        )
        
        self.model_feature_count = Gauge(
            'quant_model_feature_count',
            'Number of features used by model',
            ['env', 'model_name', 'model_version']
        )
        
        # === 策略相关指标 ===
        self.strategy_performance = Gauge(
            'quant_strategy_performance',
            'Strategy performance metrics',
            ['env', 'strategy', 'metric_type']  # metric_type: win_rate, sharpe, pnl, etc.
        )
        
        self.strategy_positions = Gauge(
            'quant_strategy_positions',
            'Current strategy positions',
            ['env', 'strategy', 'symbol', 'side']
        )

        self.account_state = Gauge(
            'quant_account_state',
            'Aggregated account snapshot metrics sourced from persistence',
            ['env', 'metric']
        )
        
        # === 订单执行指标 ===
        self.orders_total = Counter(
            'quant_orders_total',
            'Total orders generated',
            ['env', 'symbol', 'side', 'order_type', 'strategy', 'status']
        )
        # 事件型：订单事件时间（用于按时间窗口筛选明细记录）
        self.orders_event_time = Gauge(
            'quant_orders_event_time',
            'Order event time as epoch seconds',
            ['env', 'symbol', 'side', 'order_type', 'strategy', 'quantity', 'price', 'client_oid', 'trace_id']
        )

        self.order_submission_total = Counter(
            'quant_order_submission_total',
            'Orders submitted to broker',
            ['env', 'strategy']
        )

        self.order_reject_total = Counter(
            'quant_order_reject_total',
            'Orders rejected or failed by reason',
            ['env', 'strategy', 'reason']
        )

        self.order_filled_total = Counter(
            'quant_order_filled_total',
            'Orders fully filled',
            ['env', 'strategy']
        )
        
        self.fills_total = Counter(
            'quant_fills_total',
            'Total fills received',
            ['env', 'symbol', 'side', 'strategy']
        )
        # 事件型：成交事件时间（用于按时间窗口筛选明细记录）
        self.fills_event_time = Gauge(
            'quant_fills_event_time',
            'Fill event time as epoch milliseconds',
            ['env', 'symbol', 'side', 'order_type', 'strategy', 'quantity', 'price', 'client_oid', 'trace_id']
        )
        
        self.execution_latency = Histogram(
            'quant_execution_latency_seconds',
            'Time from signal to order execution',
            ['env', 'symbol', 'strategy'],
            buckets=(0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 300.0)
        )
        
        # === 风控指标 ===
        self.risk_blocks_total = Counter(
            'quant_risk_blocks_total',
            'Total orders blocked by risk management',
            ['env', 'symbol', 'strategy', 'block_reason']
        )
        
        self.risk_exposure = Gauge(
            'quant_risk_exposure',
            'Current risk exposure',
            ['env', 'strategy', 'exposure_type']  # exposure_type: notional, leverage, concentration
        )

        self.account_risk_state = Gauge(
            'quant_account_risk_state',
            'Account level risk metrics such as drawdown, leverage and cash ratio',
            ['env', 'metric']
        )

        self.position_exposure_ratio = Gauge(
            'quant_position_exposure_ratio',
            'Position exposure ratio relative to account equity',
            ['env', 'strategy', 'symbol']
        )

        self.position_exposure_notional = Gauge(
            'quant_position_exposure_notional',
            'Position exposure in notional terms',
            ['env', 'strategy', 'symbol']
        )
        
        # === 市场数据指标 ===
        self.market_data_delay = Histogram(
            'quant_market_data_delay_seconds',
            'Market data reception delay',
            ['env', 'symbol', 'data_type'],
            buckets=(0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0)
        )
        
        self.symbols_active = Gauge(
            'quant_symbols_active',
            'Number of actively traded symbols',
            ['env', 'strategy']
        )
        
        # === 转换率指标 ===
        self.conversion_rates = Gauge(
            'quant_conversion_rates',
            'Various conversion rates in the trading pipeline',
            ['env', 'conversion_type']  # signal_to_order, order_to_fill, etc.
        )
        
        # === 实时性能指标 ===
        self.realtime_pnl = Gauge(
            'quant_realtime_pnl',
            'Real-time P&L by strategy',
            ['env', 'strategy', 'symbol']
        )
        
        self.position_sizes = Gauge(
            'quant_position_sizes',
            'Current position sizes',
            ['env', 'strategy', 'symbol', 'side']
        )
        
        # === 系统健康指标 ===
        self.service_health_status = Gauge(
            'quant_service_health',
            'Service health status (1=healthy, 0=unhealthy)',
            ['env', 'service_name']
        )
        
        self.kafka_lag = Gauge(
            'quant_kafka_consumer_lag',
            'Kafka consumer lag',
            ['env', 'topic', 'consumer_group']
        )

    async def start(self):
        """启动量化交易业务监控服务"""
        logger.info("启动量化交易业务监控服务",
                   service=self.service_name,
                   env=self.env,
                   metrics_port=self.metrics_port)

        if self.ch_client:
            await self._sync_persisted_metrics_once()

        self._background_tasks = []
        if self.signal_topics:
            self._background_tasks.append(asyncio.create_task(self._monitor_signals()))
        else:
            logger.warning("未配置交易信号主题，信号监控将被跳过")

        self._background_tasks.extend(
            [
                asyncio.create_task(self._monitor_orders()),
                asyncio.create_task(self._monitor_fills()),
                asyncio.create_task(self._monitor_market_data()),
                asyncio.create_task(self._monitor_positions()),
                asyncio.create_task(self._monitor_account()),
                asyncio.create_task(self._monitor_services()),
                asyncio.create_task(self._update_derived_metrics()),
                asyncio.create_task(self._log_periodic_summary()),
            ]
        )

        if self.ch_client:
            # 启动时加载初始数据，然后依赖实时Kafka消息更新
            await self._load_initial_state()

        try:
            await asyncio.gather(*self._background_tasks)
        except KeyboardInterrupt:
            logger.info("收到停止信号，正在关闭监控服务")
        finally:
            for task in self._background_tasks:
                task.cancel()
            await self._cleanup()

    async def _monitor_signals(self):
        """监控交易信号 - 包含模型预测和策略信号"""
        consumer = AIOKafkaConsumer(
            *self.signal_topics,
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.signals',
            auto_offset_reset='latest',  # 强制使用 latest，只读取新消息
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.consumers['signals'] = consumer

        try:
            await consumer.start()
            logger.info("开始监控交易信号", topics=self.signal_topics)
            
            async for message in consumer:
                try:
                    signal_data = message.value
                    payload = signal_data.get('payload', signal_data)
                    trace_id = signal_data.get('trace_id', 'unknown')  # 从 MessageEnvelope 获取 trace_id
                    
                    # 基础信号信息
                    symbol = payload.get('symbol', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    signal_type = payload.get('signal_type', payload.get('direction', 'unknown'))
                    score = payload.get('score', 0.0)
                    strength = payload.get('signal_strength', payload.get('strength', 0.0))
                    target_position = payload.get('target_position', 0.0)
                    
                    # 转换为字符串标签 (Prometheus标签必须是字符串)
                    score_str = f"{score:.4f}" if isinstance(score, (int, float)) else str(score)
                    strength_str = f"{strength:.4f}" if isinstance(strength, (int, float)) else str(strength)
                    target_position_str = f"{target_position:.4f}" if isinstance(target_position, (int, float)) else str(target_position)
                    
                    # 更新基础信号指标
                    model_name = payload.get('model_name', 'unknown')
                    
                    # 已由 *_event_time 序列承载事件时间
                    
                    self.signals_total.labels(
                        env=self.env,
                        symbol=symbol,
                        strategy=strategy,
                        signal_type=signal_type,
                        model=model_name
                    ).inc()

                    # 设置事件创建时间（epoch秒）
                    try:
                        event_epoch = (
                            signal_data.get('event_time') or payload.get('timestamp')
                        )
                        if isinstance(event_epoch, str):
                            # 解析为UTC epoch秒
                            event_epoch_dt = datetime.fromisoformat(event_epoch.replace('Z', '+00:00'))
                            event_epoch = int(event_epoch_dt.timestamp())
                        elif isinstance(event_epoch, datetime):
                            event_epoch = int(event_epoch.timestamp())
                        elif not isinstance(event_epoch, (int, float)):
                            event_epoch = int(datetime.now(timezone.utc).timestamp())
                    except Exception:
                        event_epoch = int(datetime.now(timezone.utc).timestamp())

                    # Grafana expects epoch in milliseconds for dateTime units
                    event_ms = int(float(event_epoch) * 1000)

                    self.signals_event_time.labels(
                        env=self.env,
                        symbol=symbol,
                        strategy=strategy,
                        signal_type=signal_type,
                        model=model_name,
                        score=score_str,
                        signal_strength=strength_str,
                        target_position=target_position_str,
                        trace_id=trace_id
                    ).set(event_ms)
                    
                    # 信号分数分布
                    if isinstance(score, (int, float)):
                        self.signal_scores.labels(
                            env=self.env,
                            symbol=symbol,
                            strategy=strategy,
                            model=model_name
                        ).observe(score)
                    
                    # 信号强度分布
                    if isinstance(strength, (int, float)):
                        self.signal_strength.labels(
                            env=self.env,
                            symbol=symbol,
                            strategy=strategy
                        ).observe(strength)
                    
                    # 模型相关指标
                    model_version = payload.get('model_version', 'unknown')
                    if model_name != 'unknown':
                        self.model_predictions_total.labels(
                            env=self.env,
                            model_name=model_name,
                            model_version=model_version
                        ).inc()
                        
                        # 模型置信度
                        confidence = payload.get('confidence', abs(score) if isinstance(score, (int, float)) else 0.0)
                        self.model_confidence.labels(
                            env=self.env,
                            model_name=model_name,
                            symbol=symbol
                        ).set(confidence)
                        
                        # 特征数量
                        feature_count = payload.get('feature_count')
                        if feature_count:
                            self.model_feature_count.labels(
                                env=self.env,
                                model_name=model_name,
                                model_version=model_version
                            ).set(feature_count)
                    
                    # 缓存信号用于延迟计算 - 使用信号的实际时间戳
                    signal_timestamp = payload.get('timestamp')
                    if signal_timestamp:
                        try:
                            if isinstance(signal_timestamp, str):
                                signal_time = datetime.fromisoformat(signal_timestamp.replace('Z', '+00:00')).replace(tzinfo=None)
                            else:
                                signal_time = datetime.fromtimestamp(signal_timestamp)
                        except Exception:
                            signal_time = datetime.now()  # 解析失败时使用当前时间
                    else:
                        signal_time = datetime.now()  # 没有时间戳时使用当前时间
                        
                    signal_record = {
                        'symbol': symbol,
                        'strategy': strategy,
                        'trace_id': signal_data.get('trace_id', 'unknown'),
                        'timestamp': signal_time,
                        'score': score,
                        'strength': strength,
                        'signal_type': signal_type
                    }
                    self.signal_buffer.append(signal_record)
                    
                    # 更新策略统计
                    strategy_stats = self.strategy_metrics[strategy]
                    strategy_stats.signals_generated += 1
                    if isinstance(strength, (int, float)):
                        # 计算移动平均
                        total_signals = strategy_stats.signals_generated
                        strategy_stats.avg_signal_strength = (
                            (strategy_stats.avg_signal_strength * (total_signals - 1) + strength) / total_signals
                        )
                    
                    # 更新符号活动统计
                    self.symbol_activity[symbol]['signals'] += 1
                    
                    logger.debug("处理交易信号",
                               symbol=symbol,
                               strategy=strategy,
                               signal_type=signal_type,
                               score=score,
                               strength=strength,
                               model=model_name)
                    
                except Exception as e:
                    logger.error("处理信号消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("信号监控出错", error=str(e))

    async def _monitor_orders(self):
        """监控订单执行"""
        consumer = AIOKafkaConsumer(
            self.topics["orders"],
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.orders',
            auto_offset_reset='latest',  # 强制使用 latest，只读取新消息
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.consumers['orders'] = consumer
        
        try:
            await consumer.start()
            logger.info("开始监控订单", topic=self.topics["orders"])
            
            async for message in consumer:
                try:
                    order_data = message.value
                    payload = order_data.get('payload', order_data)
                    trace_id = order_data.get('trace_id', 'unknown')  # 从 MessageEnvelope 获取 trace_id
                    
                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    status = payload.get('status', 'unknown')
                    order_type = payload.get('order_type', 'market')
                    client_oid = payload.get('client_oid', 'unknown')
                    quantity = payload.get('quantity', 0)
                    price = payload.get('price', 0)

                    symbol_label = self._label_value(symbol)
                    side_label = self._label_value(side)
                    strategy_label = self._label_value(strategy, default="default")
                    status_label = self._label_value(status, default="pending")
                    order_type_label = self._label_value(order_type, default="market")
                    client_oid_label = self._label_value(client_oid)

                    # 转换为字符串标签 (Prometheus标签必须是字符串)
                    quantity_str = f"{quantity:.0f}" if isinstance(quantity, (int, float)) else str(quantity)
                    price_str = f"{price:.2f}" if isinstance(price, (int, float)) else str(price)

                    # 已由 *_event_time 序列承载事件时间

                    # 订单统计
                    order_labels = (
                        self.env,
                        symbol_label,
                        side_label,
                        order_type_label,
                        strategy_label,
                        status_label,
                    )
                    self.orders_total.labels(
                        env=self.env,
                        symbol=symbol_label,
                        side=side_label,
                        order_type=order_type_label,
                        strategy=strategy_label,
                        status=status_label
                    ).inc()
                    self._order_counter_totals[order_labels] += 1

                    order_key = client_oid_label if client_oid_label != 'unknown' else trace_id
                    if not order_key or order_key == 'unknown':
                        fallback = (
                            payload.get('order_id')
                            or payload.get('broker_oid')
                            or payload.get('create_time')
                        )
                        if fallback:
                            order_key = str(fallback)
                        else:
                            order_key = f"{symbol_label}-{int(time.time() * 1000)}"

                    # 设置订单创建时间（epoch秒）
                    try:
                        event_epoch = (
                            order_data.get('event_time') or payload.get('create_time')
                        )
                        if isinstance(event_epoch, str):
                            event_epoch_dt = datetime.fromisoformat(event_epoch.replace('Z', '+00:00'))
                            event_epoch = int(event_epoch_dt.timestamp())
                        elif isinstance(event_epoch, datetime):
                            event_epoch = int(event_epoch.timestamp())
                        elif not isinstance(event_epoch, (int, float)):
                            event_epoch = int(datetime.now(timezone.utc).timestamp())
                    except Exception:
                        event_epoch = int(datetime.now(timezone.utc).timestamp())

                    event_ms = int(float(event_epoch) * 1000)

                    self.orders_event_time.labels(
                        env=self.env,
                        symbol=symbol_label,
                        side=side_label,
                        order_type=order_type_label,
                        strategy=strategy_label,
                        quantity=quantity_str,
                        price=price_str,
                        client_oid=client_oid_label,
                        trace_id=trace_id
                    ).set(event_ms)

                    # 新订单处理
                    if status in ['pending', 'new', None]:
                        if self._mark_order_event(order_key, 'submitted'):
                            self.order_submission_total.labels(
                                env=self.env,
                                strategy=strategy_label,
                            ).inc()
                        # 计算执行延迟
                        if trace_id and trace_id != 'unknown':
                            self._calculate_execution_latency(trace_id, symbol_label, strategy_label)

                        # 更新策略统计
                        self.strategy_metrics[strategy].orders_placed += 1

                        # 缓存订单 - 使用订单的实际创建时间
                        order_create_time = payload.get('create_time')
                        if order_create_time:
                            try:
                                if isinstance(order_create_time, str):
                                    order_time = datetime.fromisoformat(order_create_time.replace('Z', '+00:00')).replace(tzinfo=None)
                                else:
                                    order_time = datetime.fromtimestamp(order_create_time)
                            except Exception:
                                order_time = datetime.now()  # 解析失败时使用当前时间
                        else:
                            order_time = datetime.now()  # 没有时间戳时使用当前时间
                            
                        order_record = {
                            'symbol': symbol_label,
                            'side': side_label,
                            'strategy': strategy_label,
                            'client_oid': payload.get('client_oid'),
                            'timestamp': order_time,
                            'quantity': payload.get('quantity', 0)
                        }
                        self.order_buffer.append(order_record)

                        # 更新符号活动
                        self.symbol_activity[symbol_label]['orders'] += 1

                    # 风控拦截/拒单处理
                    elif status in ['rejected', 'failed']:
                        reason_raw = (
                            payload.get('reject_reason')
                            or payload.get('error_code')
                            or status
                        )
                        reason_label = self._label_value(reason_raw, default=status)

                        if self._mark_order_event(order_key, f"reject:{reason_label}"):
                            self.order_reject_total.labels(
                                env=self.env,
                                strategy=strategy_label,
                                reason=reason_label,
                            ).inc()

                        if status == 'rejected':
                            self.risk_blocks_total.labels(
                                env=self.env,
                                symbol=symbol_label,
                                strategy=strategy_label,
                                block_reason=reason_label
                            ).inc()

                            self.strategy_metrics[strategy].risk_blocks += 1

                            logger.info("订单被风控拦截",
                                        symbol=symbol_label,
                                        strategy=strategy_label,
                                        reason=reason_label)
                        else:
                            logger.warning("订单执行失败",
                                           symbol=symbol_label,
                                           strategy=strategy_label,
                                           reason=reason_label)

                    elif status == 'filled':
                        if self._mark_order_event(order_key, 'filled'):
                            self.order_filled_total.labels(
                                env=self.env,
                                strategy=strategy_label,
                            ).inc()

                    logger.debug("处理订单消息",
                               symbol=symbol_label,
                               side=side_label,
                               strategy=strategy_label,
                               status=status_label)
                    
                except Exception as e:
                    logger.error("处理订单消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("订单监控出错", error=str(e))

    async def _monitor_fills(self):
        """监控成交执行"""
        consumer = AIOKafkaConsumer(
            self.topics["fills"],
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.fills',
            auto_offset_reset='latest',  # 强制使用 latest，只读取新消息
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.consumers['fills'] = consumer
        
        try:
            await consumer.start()
            logger.info("开始监控成交", topic=self.topics["fills"])
            
            async for message in consumer:
                try:
                    fill_data = message.value
                    payload = fill_data.get('payload', fill_data)
                    trace_id = fill_data.get('trace_id', 'unknown')  # 从 MessageEnvelope 获取 trace_id
                    
                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    client_oid = payload.get('client_oid', 'unknown')
                    fill_price = payload.get('fill_price', 0.0)
                    fill_quantity = payload.get('fill_quantity', 0.0)

                    symbol_label = self._label_value(symbol)
                    side_label = self._label_value(side)
                    strategy_label = self._label_value(strategy, default="default")
                    client_oid_label = self._label_value(client_oid)
                    order_type_label = self._label_value(payload.get('order_type', 'market'), default="market")

                    # 过滤无效的成交记录（与持久化服务保持一致）
                    if fill_quantity <= 0:
                        logger.debug("Skip fill metrics due to zero quantity", client_oid=client_oid)
                        continue
                    
                    if fill_price <= 0:
                        logger.debug("Skip fill metrics due to zero price", 
                                   client_oid=client_oid, 
                                   price=fill_price)
                        continue
                    
                    # 转换为字符串标签 (Prometheus标签必须是字符串)
                    quantity_str = f"{fill_quantity:.0f}" if isinstance(fill_quantity, (int, float)) else str(fill_quantity)
                    price_str = f"{fill_price:.2f}" if isinstance(fill_price, (int, float)) else str(fill_price)

                    # 已由 *_event_time 序列承载事件时间

                    # 成交统计
                    fill_labels = (
                        self.env,
                        symbol_label,
                        side_label,
                        strategy_label,
                        quantity_str,
                        price_str,
                    )
                    self.fills_total.labels(
                        env=self.env,
                        symbol=symbol_label,
                        side=side_label,
                        strategy=strategy_label
                    ).inc()
                    self._fill_counter_totals[fill_labels] += 1

                    # 设置成交时间（epoch秒）
                    try:
                        event_epoch = (
                            fill_data.get('event_time') or payload.get('fill_time')
                        )
                        if isinstance(event_epoch, str):
                            event_epoch_dt = datetime.fromisoformat(event_epoch.replace('Z', '+00:00'))
                            event_epoch = int(event_epoch_dt.timestamp())
                        elif isinstance(event_epoch, datetime):
                            event_epoch = int(event_epoch.timestamp())
                        elif not isinstance(event_epoch, (int, float)):
                            event_epoch = int(datetime.now(timezone.utc).timestamp())
                    except Exception:
                        event_epoch = int(datetime.now(timezone.utc).timestamp())

                    event_ms = int(float(event_epoch) * 1000)

                    self.fills_event_time.labels(
                        env=self.env,
                        symbol=symbol_label,
                        side=side_label,
                        order_type=order_type_label,
                        strategy=strategy_label,
                        quantity=quantity_str,
                        price=price_str,
                        client_oid=client_oid_label,
                        trace_id=trace_id
                    ).set(event_ms)

                    # 更新策略统计
                    self.strategy_metrics[strategy].fills_received += 1

                    # 更新符号活动
                    self.symbol_activity[symbol_label]['fills'] += 1

                    # 缓存成交记录 - 使用成交的实际时间
                    fill_time = payload.get('fill_time')
                    if fill_time:
                        try:
                            if isinstance(fill_time, str):
                                fill_timestamp = datetime.fromisoformat(fill_time.replace('Z', '+00:00')).replace(tzinfo=None)
                            else:
                                fill_timestamp = datetime.fromtimestamp(fill_time)
                        except Exception:
                            fill_timestamp = datetime.now()  # 解析失败时使用当前时间
                    else:
                        fill_timestamp = datetime.now()  # 没有时间戳时使用当前时间
                        
                    fill_record = {
                        'symbol': symbol_label,
                        'side': side_label,
                        'strategy': strategy_label,
                        'timestamp': fill_timestamp,
                        'price': fill_price,
                        'quantity': fill_quantity
                    }
                    self.fill_buffer.append(fill_record)

                    logger.debug("处理成交",
                               symbol=symbol_label,
                               side=side_label,
                               strategy=strategy_label,
                               price=fill_price,
                               quantity=fill_quantity)
                    
                except Exception as e:
                    logger.error("处理成交消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("成交监控出错", error=str(e))

    async def _monitor_market_data(self):
        """监控市场数据延迟"""
        # 如果有市场数据topic，监控数据延迟
        if self.topics.get("market_data"):
            try:
                consumer = AIOKafkaConsumer(
                    self.topics["market_data"],
                    bootstrap_servers=self.kafka_bootstrap_servers,
                    group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.market',
                    auto_offset_reset=self.config.env.kafka_auto_offset_reset,
                    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
                )

                self.consumers['market_data'] = consumer
                await consumer.start()
                logger.info("开始监控市场数据", topic=self.topics["market_data"])
                
                async for message in consumer:
                    try:
                        market_data = message.value
                        payload = market_data.get('payload', market_data)
                        
                        symbol = payload.get('symbol', 'unknown')
                        data_timestamp = payload.get('timestamp')
                        
                        if data_timestamp:
                            # 计算数据延迟
                            try:
                                if isinstance(data_timestamp, str):
                                    data_time = datetime.fromisoformat(data_timestamp.replace('Z', '+00:00'))
                                else:
                                    data_time = datetime.fromtimestamp(data_timestamp)
                                
                                delay = (datetime.now() - data_time.replace(tzinfo=None)).total_seconds()
                                if delay >= 0:  # 只记录正向延迟
                                    self.market_data_delay.labels(
                                        env=self.env,
                                        symbol=symbol,
                                        data_type='tick'
                                    ).observe(delay)
                            except Exception:
                                pass  # 忽略时间解析错误
                        
                    except Exception as e:
                        logger.error("处理市场数据消息时出错", error=str(e))
                        
            except Exception as e:
                logger.error("市场数据监控出错", error=str(e))

    async def _monitor_positions(self):
        """监控实时持仓更新"""
        consumer = AIOKafkaConsumer(
            self.topics["positions"],
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.positions',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['positions'] = consumer
        
        try:
            await consumer.start()
            logger.info("开始监控持仓更新", topic=self.topics["positions"])
            
            async for message in consumer:
                try:
                    position_data = message.value
                    payload = position_data.get('payload', position_data)
                    
                    # 提取持仓信息
                    symbol = payload.get('symbol', 'unknown')
                    strategy = payload.get('strategy', 'default')
                    quantity = float(payload.get('quantity', 0.0))
                    unrealized_pnl = float(payload.get('unrealized_pnl', 0.0))
                    realized_pnl = float(payload.get('realized_pnl', 0.0))
                    market_value = float(payload.get('market_value', 0.0))

                    symbol_label = self._label_value(symbol)
                    strategy_label = self._label_value(strategy, default="default")

                    # 更新持仓指标
                    side = "long" if quantity >= 0 else "short"
                    if quantity != 0:
                        self.position_sizes.labels(
                            env=self.env,
                            strategy=strategy_label,
                            symbol=symbol_label,
                            side=side
                        ).set(abs(quantity))
                    else:
                        # 持仓为0时清零
                        self.position_sizes.labels(
                            env=self.env,
                            strategy=strategy_label,
                            symbol=symbol_label,
                            side="long"
                        ).set(0)
                        self.position_sizes.labels(
                            env=self.env,
                            strategy=strategy_label,
                            symbol=symbol_label,
                            side="short"
                        ).set(0)

                    # 更新PnL指标
                    total_pnl = unrealized_pnl + realized_pnl
                    self.realtime_pnl.labels(
                        env=self.env,
                        strategy=strategy_label,
                        symbol=symbol_label
                    ).set(total_pnl)

                    if quantity != 0:
                        notional = market_value
                        if notional <= 0:
                            price_hint = float(
                                payload.get('last_price')
                                or payload.get('price')
                                or payload.get('avg_cost')
                                or 0.0
                            )
                            notional = abs(quantity) * max(price_hint, 0.0)
                        signed_exposure = math.copysign(abs(notional), quantity)
                        self.latest_positions_snapshot[(strategy_label, symbol_label)] = {
                            'notional': abs(signed_exposure),
                            'signed_exposure': signed_exposure,
                        }
                    else:
                        self.latest_positions_snapshot.pop((strategy_label, symbol_label), None)

                    self._recalculate_exposure_metrics()

                    logger.debug("持仓指标已更新",
                               symbol=symbol_label,
                               strategy=strategy_label,
                               quantity=quantity,
                               pnl=total_pnl)
                    
                except Exception as e:
                    logger.error("处理持仓消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("持仓监控出错", error=str(e))

    async def _monitor_account(self):
        """监控实时账户更新"""
        consumer = AIOKafkaConsumer(
            self.topics["account"],
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.account',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['account'] = consumer
        
        try:
            await consumer.start()
            logger.info("开始监控账户更新", topic=self.topics["account"])
            
            async for message in consumer:
                try:
                    account_data = message.value
                    payload = account_data.get('payload', account_data)
                    
                    # 提取账户信息
                    cash_balance = float(payload.get('cash_balance', 0.0))
                    total_equity = float(payload.get('total_equity', 0.0))
                    total_pnl = float(payload.get('total_pnl', 0.0))
                    
                    # 更新账户状态指标
                    self.account_state.labels(env=self.env, metric="cash_balance").set(cash_balance)
                    self.account_state.labels(env=self.env, metric="total_equity").set(total_equity)
                    self.account_state.labels(env=self.env, metric="total_pnl").set(total_pnl)

                    account_ts = payload.get('timestamp') or account_data.get('timestamp')
                    parsed_ts = self._parse_timestamp(account_ts)
                    self._update_account_metrics(cash_balance, total_equity, parsed_ts)

                    logger.debug("账户指标已更新",
                               cash_balance=cash_balance,
                               total_equity=total_equity,
                               total_pnl=total_pnl)
                    
                except Exception as e:
                    logger.error("处理账户消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("账户监控出错", error=str(e))

    async def _load_initial_state(self):
        """启动时从数据库加载初始状态"""
        try:
            logger.info("加载初始状态数据")
            await asyncio.to_thread(self._refresh_persisted_metrics)
            logger.info("初始状态数据加载完成")
        except Exception as e:
            logger.error("加载初始状态失败", error=str(e))

    async def _monitor_persisted_state(self):
        """定期同步 ClickHouse 中的持久化指标"""
        while True:
            try:
                await self._sync_persisted_metrics_once()
            except Exception as exc:  # pragma: no cover - 防御性记录
                logger.warning("同步持久化指标失败", error=str(exc))
            await asyncio.sleep(self.persistence_poll_interval)

    async def _sync_persisted_metrics_once(self):
        if not self.ch_client:
            return
        await asyncio.to_thread(self._refresh_persisted_metrics)

    def _refresh_persisted_metrics(self) -> None:
        """从 ClickHouse 查询最新订单/成交/持仓快照并更新指标"""

        env = self.env

        # 订单累计
        try:
            order_rows = self.ch_client.execute(
                """
                SELECT symbol, side, order_type, strategy, status,
                       quantity, price, client_oid, trace_id, 
                       toString(min(create_time)) as event_time, count() AS cnt
                FROM trading.orders_unified_core
                WHERE env = %(env)s AND account_id = %(account_id)s
                GROUP BY symbol, side, order_type, strategy, status, quantity, price, client_oid, trace_id
                """,
                {"env": env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询订单持久化数据失败", error=str(exc))
            order_rows = []

        for symbol, side, order_type, strategy, status, quantity, price, client_oid, trace_id, event_time, count in order_rows:
            # 格式化数量和价格
            quantity_str = f"{quantity:.0f}" if isinstance(quantity, (int, float)) else str(quantity)
            price_str = f"{price:.2f}" if isinstance(price, (int, float)) else str(price)
            
            labels = (
                env,
                self._label_value(symbol),
                self._label_value(side),
                self._label_value(order_type, default="market"),
                self._label_value(strategy, default="default"),
                self._label_value(status, default="pending"),
            )
            recorded = self._order_counter_totals.get(labels, 0)
            if count > recorded:
                self.orders_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    side=labels[2],
                    order_type=labels[3],
                    strategy=labels[4],
                    status=labels[5]
                ).inc(count - recorded)
                self._order_counter_totals[labels] = count

        # 成交累计
        try:
            fill_rows = self.ch_client.execute(
                """
                SELECT symbol, side, strategy, count() AS cnt
                FROM trading.fills_core
                WHERE env = %(env)s AND account_id = %(account_id)s
                GROUP BY symbol, side, strategy
                """,
                {"env": env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询成交持久化数据失败", error=str(exc))
            fill_rows = []

        for symbol, side, strategy, count in fill_rows:
            labels = (
                env,
                self._label_value(symbol),
                self._label_value(side),
                self._label_value(strategy, default="default"),
            )
            recorded = self._fill_counter_totals.get(labels, 0)
            if count > recorded:
                self.fills_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    side=labels[2],
                    strategy=labels[3]
                ).inc(count - recorded)
                self._fill_counter_totals[labels] = count

        # 最新持仓快照
        latest_position_ts = None
        try:
            ts_rows = self.ch_client.execute(
                "SELECT max(timestamp) FROM trading.positions_snapshot WHERE env = %(env)s AND account_id = %(account_id)s",
                {"env": env, "account_id": self.account_id},
            )
            if ts_rows and ts_rows[0][0] is not None:
                latest_position_ts = ts_rows[0][0]
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询持仓快照时间失败", error=str(exc))

        active_labels: Set[Tuple[str, str, str, str]] = set()
        active_pnl_labels: Set[Tuple[str, str, str]] = set()
        if latest_position_ts:
            try:
                position_rows = self.ch_client.execute(
                    """
                    SELECT symbol, strategy, quantity, avg_cost, market_value, unrealized_pnl, realized_pnl
                    FROM trading.positions_snapshot
                    WHERE env = %(env)s AND account_id = %(account_id)s AND timestamp = %(ts)s
                    """,
                    {"env": env, "account_id": self.account_id, "ts": latest_position_ts},
                )
            except Exception as exc:  # pragma: no cover - 仅日志
                logger.warning("查询持仓快照失败", error=str(exc))
                position_rows = []

            positions_snapshot: Dict[Tuple[str, str], Dict[str, float]] = {}

            for symbol, strategy, quantity, avg_cost, market_value, unrealized_pnl, realized_pnl in position_rows:
                symbol_label = self._label_value(symbol)
                strategy_label = self._label_value(strategy, default="default")
                qty = float(quantity or 0.0)
                side_label = "long" if qty >= 0 else "short"
                if qty != 0:
                    active_labels.add((env, strategy_label, symbol_label, side_label))
                    self.position_sizes.labels(
                        env=env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                        side=side_label,
                    ).set(abs(qty))
                    notional = float(market_value or 0.0)
                    if notional <= 0 and qty != 0:
                        notional = abs(qty) * float(avg_cost or 0.0)
                    signed_exposure = math.copysign(abs(notional), qty)
                    positions_snapshot[(strategy_label, symbol_label)] = {
                        'notional': abs(signed_exposure),
                        'signed_exposure': signed_exposure,
                    }
                pnl_value = float(unrealized_pnl or 0.0) + float(realized_pnl or 0.0)
                self.realtime_pnl.labels(
                    env=env,
                    strategy=strategy_label,
                    symbol=symbol_label,
                ).set(pnl_value)
                active_pnl_labels.add((env, strategy_label, symbol_label))

            if positions_snapshot:
                self.latest_positions_snapshot = positions_snapshot
            else:
                self.latest_positions_snapshot.clear()

        stale_labels = self._position_gauge_labels - active_labels
        for label in stale_labels:
            env_label, strategy_label, symbol_label, side_label = label
            self.position_sizes.labels(
                env=env_label,
                strategy=strategy_label,
                symbol=symbol_label,
                side=side_label,
            ).set(0)
        self._position_gauge_labels = active_labels

        stale_pnl_labels = self._pnl_labels - active_pnl_labels
        for label in stale_pnl_labels:
            env_label, strategy_label, symbol_label = label
            self.realtime_pnl.labels(
                env=env_label,
                strategy=strategy_label,
                symbol=symbol_label,
            ).set(0)
        self._pnl_labels = active_pnl_labels

        # 账户快照
        try:
            account_rows = self.ch_client.execute(
                """
                SELECT timestamp, cash_balance, total_equity, total_pnl
                FROM trading.account_snapshot
                WHERE env = %(env)s AND account_id = %(account_id)s
                ORDER BY timestamp DESC
                LIMIT 1
                """,
                {"env": env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询账户快照失败", error=str(exc))
            account_rows = []

        if account_rows:
            snapshot_ts, cash_balance, total_equity, total_pnl = account_rows[0]
            cash_balance_val = float(cash_balance or 0.0)
            total_equity_val = float(total_equity or 0.0)
            total_pnl_val = float(total_pnl or 0.0)

            self.account_state.labels(env=env, metric="cash_balance").set(cash_balance_val)
            self.account_state.labels(env=env, metric="total_equity").set(total_equity_val)
            self.account_state.labels(env=env, metric="total_pnl").set(total_pnl_val)

            parsed_ts = snapshot_ts
            if isinstance(parsed_ts, datetime) and parsed_ts.tzinfo is None:
                parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)
            elif not isinstance(parsed_ts, datetime):
                parsed_ts = None

            self._update_account_metrics(
                cash_balance_val,
                total_equity_val,
                parsed_ts if isinstance(parsed_ts, datetime) else None,
            )

        self._recalculate_exposure_metrics()

    async def _monitor_services(self):
        """监控服务健康状态"""
        await asyncio.sleep(5)  # 等待服务启动

        async with aiohttp.ClientSession() as session:
            while True:
                for service_name, health_url in self.services.items():
                    try:
                        async with session.get(health_url, timeout=5) as resp:
                            if resp.status == 200:
                                self.service_health_status.labels(
                                    env=self.env,
                                    service_name=service_name
                                ).set(1)
                                self.service_health[service_name] = {
                                    'status': 'healthy',
                                    'last_check': datetime.now()
                                }
                            else:
                                self.service_health_status.labels(
                                    env=self.env,
                                    service_name=service_name
                                ).set(0)
                                self.service_health[service_name] = {
                                    'status': 'unhealthy',
                                    'last_check': datetime.now(),
                                    'error': f'HTTP {resp.status}'
                                }
                    except Exception as e:
                        self.service_health_status.labels(
                            env=self.env,
                            service_name=service_name
                        ).set(0)
                        self.service_health[service_name] = {
                            'status': 'error',
                            'last_check': datetime.now(),
                            'error': str(e)
                        }
                
                await asyncio.sleep(10)  # 每10秒检查一次，平衡实时性和性能

    async def _update_derived_metrics(self):
        """更新衍生指标"""
        while True:
            await asyncio.sleep(60)  # 每分钟更新一次
            
            try:
                # 更新转换率
                for strategy, stats in self.strategy_metrics.items():
                    if stats.signals_generated > 0:
                        signal_to_order_rate = (stats.orders_placed / stats.signals_generated) * 100
                        self.conversion_rates.labels(
                            env=self.env,
                            conversion_type=f'signal_to_order_{strategy}'
                        ).set(signal_to_order_rate)
                    
                    if stats.orders_placed > 0:
                        order_to_fill_rate = (stats.fills_received / stats.orders_placed) * 100
                        self.conversion_rates.labels(
                            env=self.env,
                            conversion_type=f'order_to_fill_{strategy}'
                        ).set(order_to_fill_rate)
                    
                    # 更新策略性能指标
                    if stats.fills_received > 0:
                        win_rate = stats.win_rate
                        self.strategy_performance.labels(
                            env=self.env,
                            strategy=strategy,
                            metric_type='win_rate'
                        ).set(win_rate)
                    
                    # 更新平均信号强度
                    self.strategy_performance.labels(
                        env=self.env,
                        strategy=strategy,
                        metric_type='avg_signal_strength'
                    ).set(stats.avg_signal_strength)
                
                # 更新活跃符号数量 - 从所有活动中统计唯一标的
                active_symbols = set()
                
                # 从信号中统计
                for symbol in self.symbol_activity.keys():
                    if self.symbol_activity[symbol]['signals'] > 0:
                        active_symbols.add(symbol)
                
                # 从策略指标中统计（包含订单和成交的标的）
                for strategy_data in self.strategy_metrics.values():
                    for symbol in getattr(strategy_data, 'symbols', []):
                        active_symbols.add(symbol)
                
                # 如果没有从内存中获取到，尝试从当前活跃的标的集合中统计
                if not active_symbols:
                    # 统计最近有活动的标的
                    active_symbols = set(self.symbol_activity.keys())
                
                active_symbols_count = len(active_symbols) if active_symbols else len(self.symbol_activity)
                
                self.symbols_active.labels(
                    env=self.env,
                    strategy='all'
                ).set(active_symbols_count)

            except Exception as e:
                logger.error("更新衍生指标时出错", error=str(e))

    def _mark_order_event(self, order_key: str, event: str) -> bool:
        """记录订单事件，避免重复计数，同时控制缓存规模。"""

        if not order_key or order_key == 'unknown':
            return True

        events = self._order_event_tracker.get(order_key)
        if events is None:
            events = set()
            self._order_event_tracker[order_key] = events
        if event in events:
            return False

        events.add(event)
        self._order_event_tracker.move_to_end(order_key)
        while len(self._order_event_tracker) > self._order_event_cache_limit:
            self._order_event_tracker.popitem(last=False)
        return True

    def _update_account_metrics(
        self,
        cash_balance: float,
        total_equity: float,
        timestamp: Optional[datetime] = None,
    ) -> None:
        """更新账户级风险指标并触发衍生指标计算。"""

        self._latest_cash_balance = float(cash_balance)
        self._latest_total_equity = float(total_equity)

        now = timestamp or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        current_day = now.astimezone(timezone.utc).date()

        if self._drawdown_day != current_day:
            self._drawdown_day = current_day
            self._equity_peak_today = total_equity
            self._max_drawdown_today = 0.0
        else:
            self._equity_peak_today = max(self._equity_peak_today, total_equity)

        drawdown = 0.0
        if self._equity_peak_today > 0:
            drawdown = max((self._equity_peak_today - total_equity) / self._equity_peak_today, 0.0)
        self._max_drawdown_today = max(self._max_drawdown_today, drawdown)

        self.account_risk_state.labels(env=self.env, metric='current_drawdown').set(drawdown)
        self.account_risk_state.labels(env=self.env, metric='max_drawdown').set(self._max_drawdown_today)

        self._recalculate_exposure_metrics()

    def _recalculate_exposure_metrics(self) -> None:
        """根据最新持仓与账户数据计算敞口、杠杆等风险指标。"""

        total_equity = self._latest_total_equity
        cash_balance = self._latest_cash_balance

        gross_exposure = 0.0
        net_exposure = 0.0
        max_concentration = 0.0
        strategy_gross: Dict[str, float] = defaultdict(float)
        strategy_net: Dict[str, float] = defaultdict(float)

        new_ratio_labels: Set[Tuple[str, str, str]] = set()
        new_notional_labels: Set[Tuple[str, str, str]] = set()
        new_risk_labels: Set[Tuple[str, str, str]] = set()

        for (strategy_label, symbol_label), data in self.latest_positions_snapshot.items():
            notional = float(max(data.get('notional', 0.0), 0.0))
            signed = float(data.get('signed_exposure', 0.0))

            gross_exposure += notional
            net_exposure += signed

            strategy_gross[strategy_label] += notional
            strategy_net[strategy_label] += signed

            ratio = notional / total_equity if total_equity > 0 else 0.0
            self.position_exposure_ratio.labels(
                env=self.env,
                strategy=strategy_label,
                symbol=symbol_label,
            ).set(ratio)
            self.position_exposure_notional.labels(
                env=self.env,
                strategy=strategy_label,
                symbol=symbol_label,
            ).set(notional)

            new_ratio_labels.add((self.env, strategy_label, symbol_label))
            new_notional_labels.add((self.env, strategy_label, symbol_label))

            max_concentration = max(max_concentration, ratio)

        # 清理过期的敞口标签
        stale_ratio = self._exposure_ratio_labels - new_ratio_labels
        for env_label, strategy_label, symbol_label in stale_ratio:
            self.position_exposure_ratio.labels(
                env=env_label,
                strategy=strategy_label,
                symbol=symbol_label,
            ).set(0.0)
        self._exposure_ratio_labels = new_ratio_labels

        stale_notional = self._exposure_notional_labels - new_notional_labels
        for env_label, strategy_label, symbol_label in stale_notional:
            self.position_exposure_notional.labels(
                env=env_label,
                strategy=strategy_label,
                symbol=symbol_label,
            ).set(0.0)
        self._exposure_notional_labels = new_notional_labels

        gross_ratio = gross_exposure / total_equity if total_equity > 0 else 0.0
        net_leverage = abs(net_exposure) / total_equity if total_equity > 0 else 0.0
        cash_ratio = cash_balance / total_equity if total_equity > 0 else 0.0

        self.account_risk_state.labels(env=self.env, metric='gross_exposure_ratio').set(gross_ratio)
        self.account_risk_state.labels(env=self.env, metric='gross_exposure_value').set(gross_exposure)
        self.account_risk_state.labels(env=self.env, metric='net_exposure_value').set(net_exposure)
        self.account_risk_state.labels(env=self.env, metric='net_leverage').set(net_leverage)
        self.account_risk_state.labels(env=self.env, metric='cash_ratio').set(cash_ratio)
        self.account_risk_state.labels(env=self.env, metric='max_single_concentration').set(max_concentration)

        # 按策略写入敞口指标
        for strategy_label, value in strategy_gross.items():
            new_risk_labels.add((self.env, strategy_label, 'gross_notional'))
            self.risk_exposure.labels(
                env=self.env,
                strategy=strategy_label,
                exposure_type='gross_notional',
            ).set(value)

            ratio = value / total_equity if total_equity > 0 else 0.0
            new_risk_labels.add((self.env, strategy_label, 'gross_ratio'))
            self.risk_exposure.labels(
                env=self.env,
                strategy=strategy_label,
                exposure_type='gross_ratio',
            ).set(ratio)

        for strategy_label, value in strategy_net.items():
            new_risk_labels.add((self.env, strategy_label, 'net_notional'))
            self.risk_exposure.labels(
                env=self.env,
                strategy=strategy_label,
                exposure_type='net_notional',
            ).set(value)

            leverage = abs(value) / total_equity if total_equity > 0 else 0.0
            new_risk_labels.add((self.env, strategy_label, 'net_leverage'))
            self.risk_exposure.labels(
                env=self.env,
                strategy=strategy_label,
                exposure_type='net_leverage',
            ).set(leverage)

        # 汇总策略=all
        new_risk_labels.add((self.env, 'all', 'gross_notional'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='gross_notional',
        ).set(gross_exposure)

        new_risk_labels.add((self.env, 'all', 'gross_ratio'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='gross_ratio',
        ).set(gross_ratio)

        new_risk_labels.add((self.env, 'all', 'net_notional'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='net_notional',
        ).set(net_exposure)

        new_risk_labels.add((self.env, 'all', 'net_leverage'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='net_leverage',
        ).set(net_leverage)

        new_risk_labels.add((self.env, 'all', 'cash_ratio'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='cash_ratio',
        ).set(cash_ratio)

        new_risk_labels.add((self.env, 'all', 'max_concentration'))
        self.risk_exposure.labels(
            env=self.env,
            strategy='all',
            exposure_type='max_concentration',
        ).set(max_concentration)

        stale_risk = self._risk_exposure_labels - new_risk_labels
        for env_label, strategy_label, exposure_type in stale_risk:
            self.risk_exposure.labels(
                env=env_label,
                strategy=strategy_label,
                exposure_type=exposure_type,
            ).set(0.0)
        self._risk_exposure_labels = new_risk_labels

    def _calculate_execution_latency(self, trace_id: str, symbol: str, strategy: str):
        """计算执行延迟"""
        now = datetime.now()
        for signal in reversed(self.signal_buffer):
            if signal.get('trace_id') == trace_id:
                latency = (now - signal['timestamp']).total_seconds()
                self.execution_latency.labels(
                    env=self.env,
                    symbol=symbol,
                    strategy=strategy
                ).observe(latency)
                break

    async def _log_periodic_summary(self):
        """定期记录摘要信息"""
        while True:
            await asyncio.sleep(300)  # 每5分钟记录一次
            
            try:
                total_signals = sum(stats.signals_generated for stats in self.strategy_metrics.values())
                total_orders = sum(stats.orders_placed for stats in self.strategy_metrics.values())
                total_fills = sum(stats.fills_received for stats in self.strategy_metrics.values())
                total_risk_blocks = sum(stats.risk_blocks for stats in self.strategy_metrics.values())
                
                logger.info("量化交易系统监控摘要",
                           total_signals=total_signals,
                           total_orders=total_orders,
                           total_fills=total_fills,
                           total_risk_blocks=total_risk_blocks,
                           active_symbols=len(self.symbol_activity),
                           active_strategies=len(self.strategy_metrics),
                           healthy_services=sum(1 for h in self.service_health.values() 
                                              if h.get('status') == 'healthy'))
                
            except Exception as e:
                logger.error("记录摘要信息时出错", error=str(e))

    async def _cleanup(self):
        """清理资源"""
        logger.info("清理量化交易监控服务资源")
        for consumer in self.consumers.values():
            try:
                await consumer.stop()
            except:
                pass

        if self.ch_client:
            try:
                self.ch_client.disconnect()
            except Exception:  # pragma: no cover - best effort
                pass

    @staticmethod
    def _label_value(value: Any, default: str = "unknown") -> str:
        if value is None:
            return default
        if isinstance(value, str):
            stripped = value.strip()
            return stripped if stripped else default
        return str(value)


async def main():
    """主函数"""
    import argparse
    
    parser = argparse.ArgumentParser(description="量化交易业务监控服务")
    parser.add_argument("--env", choices=["dev", "paper", "live"], default="dev",
                       help="环境 (default: dev)")
    parser.add_argument("--port", type=int, default=9007,
                       help="Prometheus指标端口 (default: 9007)")
    
    args = parser.parse_args()
    
    service = QuantTradingMetricsService(
        service_name="quant_trading_metrics",
        env=args.env,
        metrics_port=args.port
    )
    
    await service.start()


if __name__ == "__main__":
    asyncio.run(main())
