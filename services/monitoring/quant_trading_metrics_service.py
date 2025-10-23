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
import os
import time
import aiohttp
from datetime import datetime, timedelta, timezone
import pytz
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

import structlog
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server
from configs.base import TradingConfig
from infrastructure.clickhouse.client import create_client
from monitoring.observability import setup_observability
from services.common.risk_reasons import normalize_reason_code, translate_reason_code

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


class DedupCache:
    """Bounded cache for deduplicating incoming events by key."""

    def __init__(self, max_size: int = 200_000):
        self.max_size = max_size
        self._items: Set[str] = set()
        self._order: deque[str] = deque()

    def mark(self, key: Optional[str]) -> bool:
        """Return True if key is new and record it; False if seen before or invalid."""

        if not key:
            return False
        if key in self._items:
            return False

        self._items.add(key)
        self._order.append(key)

        if len(self._order) > self.max_size:
            oldest = self._order.popleft()
            self._items.discard(oldest)

        return True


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
            "risk": self.config.kafka_topics.format(env=env, topic_type="risk"),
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
        self._signal_counter_totals: Dict[Tuple[str, str, str, str, str], int] = defaultdict(int)
        self._order_counter_totals: Dict[Tuple[str, str, str, str, str, str], int] = defaultdict(int)
        self._fill_counter_totals: Dict[Tuple[str, str, str, str], int] = defaultdict(int)
        self._risk_counter_totals: Dict[Tuple[str, str, str, str], int] = defaultdict(int)
        self._position_gauge_labels: Set[Tuple[str, str, str, str]] = set()
        self._position_detail_labels: Set[Tuple[str, str, str, str]] = set()
        self._position_detail_series: Dict[
            Tuple[str, str, str, str],
            Tuple[str, str, str, str, str, str, str, str, str, str],
        ] = {}
        self._pnl_labels: Set[Tuple[str, str, str]] = set()

        # 时间序列数据
        self.signal_buffer = deque(maxlen=1000)
        self.order_buffer = deque(maxlen=1000)
        self.fill_buffer = deque(maxlen=1000)
        self.performance_buffer = deque(maxlen=100)
        self._latest_signal_timestamp: Optional[datetime] = None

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
        self._peak_equity: float = 0.0

        dedup_cache_size = int(os.getenv("TRADING_METRICS_DEDUP_CACHE", "200000"))
        self._order_dedup = DedupCache(dedup_cache_size)
        self._fill_dedup = DedupCache(dedup_cache_size)
        self._risk_dedup = DedupCache(dedup_cache_size)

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

        self.portfolio_utilization = Gauge(
            'quant_portfolio_utilization_percent',
            'Portfolio position usage as percent of equity',
            ['env']
        )

        self.portfolio_drawdown = Gauge(
            'quant_portfolio_drawdown_percent',
            'Current drawdown from peak equity in percent',
            ['env']
        )

        self.portfolio_cash_ratio = Gauge(
            'quant_portfolio_cash_ratio_percent',
            'Cash balance as percent of total equity',
            ['env']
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

        self.position_details = Gauge(
            'quant_position_details',
            'Detailed metrics for active positions',
            ['env', 'strategy', 'symbol', 'side', 'quantity', 'avg_cost', 'market_value', 'unrealized_pnl', 'realized_pnl', 'total_pnl']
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
                asyncio.create_task(self._monitor_risk_events()),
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

                    labels = (self.env, symbol, strategy, signal_type, model_name)
                    self._signal_counter_totals[labels] += 1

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
                                dt = datetime.fromisoformat(signal_timestamp.replace('Z', '+00:00'))
                                signal_time = dt.replace(tzinfo=None)
                            elif isinstance(signal_timestamp, (int, float)):
                                signal_time = datetime.fromtimestamp(signal_timestamp)
                            elif isinstance(signal_timestamp, datetime):
                                dt_val = signal_timestamp
                                signal_time = dt_val.replace(tzinfo=None)
                            else:
                                signal_time = datetime.utcnow()
                        except Exception:
                            signal_time = datetime.utcnow()
                    else:
                        signal_time = datetime.utcnow()
                        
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
                    self._latest_signal_timestamp = signal_time
                    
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

                    client_oid = payload.get('client_oid')
                    if not client_oid:
                        logger.debug("跳过缺少client_oid的订单消息", trace_id=trace_id)
                        continue

                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    order_type = payload.get('order_type', 'market')
                    status_raw = payload.get('status')
                    quantity = payload.get('quantity', 0)
                    price = payload.get('price', 0)

                    # 转换为字符串标签 (Prometheus标签必须是字符串)
                    quantity_str = f"{quantity:.0f}" if isinstance(quantity, (int, float)) else str(quantity)
                    price_str = f"{price:.2f}" if isinstance(price, (int, float)) else str(price)

                    # 设置订单创建时间（epoch毫秒）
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
                        symbol=symbol,
                        side=side,
                        order_type=order_type,
                        strategy=strategy,
                        quantity=quantity_str,
                        price=price_str,
                        client_oid=client_oid,
                        trace_id=trace_id
                    ).set(event_ms)

                    symbol_label = self._label_value(symbol)
                    side_label = self._label_value(side)
                    order_type_label = self._label_value(order_type, default='market')
                    strategy_label = self._label_value(strategy, default='default')

                    if self._order_dedup.mark(client_oid):
                        status_label = 'created'
                        self.orders_total.labels(
                            env=self.env,
                            symbol=symbol_label,
                            side=side_label,
                            order_type=order_type_label,
                            strategy=strategy_label,
                            status=status_label
                        ).inc()

                        labels = (
                            self.env,
                            symbol_label,
                            side_label,
                            order_type_label,
                            strategy_label,
                            status_label,
                        )
                        self._order_counter_totals[labels] += 1

                        if trace_id and trace_id != 'unknown':
                            self._calculate_execution_latency(trace_id, symbol, strategy)

                        strategy_stats = self.strategy_metrics[strategy]
                        strategy_stats.orders_placed += 1

                        order_create_time = payload.get('create_time')
                        if order_create_time:
                            try:
                                if isinstance(order_create_time, str):
                                    order_time = datetime.fromisoformat(order_create_time.replace('Z', '+00:00')).replace(tzinfo=None)
                                else:
                                    order_time = datetime.fromtimestamp(order_create_time)
                            except Exception:
                                order_time = datetime.now()
                        else:
                            order_time = datetime.now()

                        order_record = {
                            'symbol': symbol,
                            'side': side,
                            'strategy': strategy,
                            'client_oid': client_oid,
                            'timestamp': order_time,
                            'quantity': payload.get('quantity', 0)
                        }
                        self.order_buffer.append(order_record)
                        self.symbol_activity[symbol]['orders'] += 1

                    logger.debug(
                        "处理订单消息",
                        symbol=symbol,
                        side=side,
                        strategy=strategy,
                        status=status_raw,
                    )
                    
                except Exception as e:
                    logger.error("处理订单消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("订单监控出错", error=str(e))

    async def _monitor_risk_events(self):
        """监控风控拦截事件"""
        consumer = AIOKafkaConsumer(
            self.topics["risk"],
            bootstrap_servers=self.kafka_bootstrap_servers,
            group_id=f'{self.config.env.kafka_group_id_prefix}.metrics.risk',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )

        self.consumers['risk'] = consumer

        try:
            await consumer.start()
            logger.info("开始监控风控事件", topic=self.topics["risk"])

            async for message in consumer:
                try:
                    risk_data = message.value
                    payload = risk_data.get('payload', risk_data)

                    event_id = (
                        payload.get('event_id')
                        or risk_data.get('event_id')
                        or payload.get('trace_id')
                        or risk_data.get('trace_id')
                    )
                    if not event_id:
                        composite = (
                            payload.get('symbol'),
                            payload.get('client_oid'),
                            payload.get('reason_code'),
                            payload.get('event_time'),
                        )
                        event_id = ':'.join(str(item) for item in composite if item is not None)

                    if not self._risk_dedup.mark(str(event_id)):
                        continue

                    symbol = payload.get('symbol', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    raw_reason_value = (
                        payload.get('reason_code')
                        or payload.get('reason_display')
                        or payload.get('reason')
                        or 'unknown'
                    )
                    reason_code = normalize_reason_code(str(raw_reason_value))
                    reason_display = translate_reason_code(
                        reason_code,
                        original_text=payload.get('reason_display')
                        or payload.get('reason')
                        or str(raw_reason_value),
                    )
                    block_reason = self._label_value(reason_display, default='未知原因')
                    symbol_label = self._label_value(symbol)
                    strategy_label = self._label_value(strategy, default='default')

                    self.risk_blocks_total.labels(
                        env=self.env,
                        symbol=symbol_label,
                        strategy=strategy_label,
                        block_reason=block_reason
                    ).inc()

                    labels = (self.env, symbol_label, strategy_label, block_reason)
                    self._risk_counter_totals[labels] += 1
                    self.strategy_metrics[strategy].risk_blocks += 1

                    logger.debug(
                        "记录风控拦截事件",
                        symbol=symbol,
                        strategy=strategy,
                        reason=block_reason,
                        reason_code=reason_code,
                        event_id=event_id,
                    )
                except Exception as e:
                    logger.error("处理风控事件时出错", error=str(e))

        except Exception as e:
            logger.error("风控事件监控出错", error=str(e))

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

                    client_oid = payload.get('client_oid')
                    if not client_oid:
                        logger.debug("Skip fill metrics due to missing client_oid", trace_id=trace_id)
                        continue

                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    fill_price = payload.get('fill_price', 0.0)
                    fill_quantity = payload.get('fill_quantity', 0.0)

                    # 过滤无效的成交记录（与持久化服务保持一致）
                    if fill_quantity <= 0:
                        logger.debug("Skip fill metrics due to zero quantity", client_oid=client_oid)
                        continue

                    if fill_price <= 0:
                        logger.debug(
                            "Skip fill metrics due to zero price",
                            client_oid=client_oid,
                            price=fill_price,
                        )
                        continue

                    symbol_label = self._label_value(symbol)
                    side_label = self._label_value(side)
                    strategy_label = self._label_value(strategy, default='default')

                    fill_event_id = (
                        payload.get('fill_id')
                        or fill_data.get('fill_id')
                        or f"{client_oid}:{payload.get('fill_time')}:{fill_price}:{fill_quantity}"
                    )
                    if not self._fill_dedup.mark(str(fill_event_id)):
                        continue

                    # 转换为字符串标签 (Prometheus标签必须是字符串)
                    quantity_str = f"{fill_quantity:.0f}" if isinstance(fill_quantity, (int, float)) else str(fill_quantity)
                    price_str = f"{fill_price:.2f}" if isinstance(fill_price, (int, float)) else str(fill_price)

                    # 成交统计
                    fill_labels = (
                        self.env,
                        symbol_label,
                        side_label,
                        strategy_label,
                    )
                    self.fills_total.labels(
                        env=self.env,
                        symbol=symbol_label,
                        side=side_label,
                        strategy=strategy_label
                    ).inc()
                    self._fill_counter_totals[fill_labels] += 1

                    # 设置成交时间（epoch毫秒）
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
                        symbol=symbol,
                        side=side,
                        order_type=payload.get('order_type', 'market'),
                        strategy=strategy,
                        quantity=quantity_str,
                        price=price_str,
                        client_oid=client_oid,
                        trace_id=trace_id
                    ).set(event_ms)

                    # 更新策略统计
                    self.strategy_metrics[strategy].fills_received += 1

                    # 更新符号活动
                    self.symbol_activity[symbol]['fills'] += 1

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
                        'symbol': symbol,
                        'side': side,
                        'strategy': strategy,
                        'timestamp': fill_timestamp,
                        'price': fill_price,
                        'quantity': fill_quantity
                    }
                    self.fill_buffer.append(fill_record)

                    logger.debug(
                        "处理成交",
                        symbol=symbol,
                        side=side,
                        strategy=strategy,
                        price=fill_price,
                        quantity=fill_quantity,
                        fill_id=fill_event_id,
                    )
                    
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

    def _load_positions_from_db(self):
        """从数据库加载持仓快照并初始化指标"""
        query = """
        SELECT symbol, quantity, avg_cost, market_value, unrealized_pnl, realized_pnl, strategy
        FROM trading.positions_snapshot
        WHERE env = %(env)s
          AND timestamp = (
              SELECT max(timestamp)
              FROM trading.positions_snapshot
              WHERE env = %(env)s
          )
        """
        
        try:
            rows = self.ch_client.execute(
                query,
                {"env": self.env},
            )
            
            count = 0
            for row in rows:
                symbol = row[0]
                quantity = float(row[1]) if row[1] else 0.0
                avg_cost = float(row[2]) if row[2] else 0.0
                market_value = float(row[3]) if row[3] else 0.0
                unrealized_pnl = float(row[4]) if row[4] else 0.0
                realized_pnl = float(row[5]) if row[5] else 0.0
                strategy = row[6] if row[6] else 'default'

                symbol_label = self._label_value(symbol, default="unknown")
                strategy_label = self._label_value(strategy, default="default")

                # 初始化持仓指标
                side = "long" if quantity >= 0 else "short"
                if quantity != 0:
                    self.position_sizes.labels(
                        env=self.env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                        side=side
                    ).set(abs(quantity))

                    quantity_label = f"{abs(quantity):.0f}"
                    avg_cost_label = f"{abs(avg_cost):.2f}"
                    market_value_label = f"{abs(market_value):.2f}"
                    unrealized_label = f"{unrealized_pnl:.2f}"
                    realized_label = f"{realized_pnl:.2f}"
                    total_label = f"{(unrealized_pnl + realized_pnl):.2f}"

                    key = (self.env, strategy_label, symbol_label, side)
                    self._remove_position_detail_series(key)

                    # 一次性设置所有持仓明细字段
                    self.position_details.labels(
                        env=self.env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                        side=side,
                        quantity=quantity_label,
                        avg_cost=avg_cost_label,
                        market_value=market_value_label,
                        unrealized_pnl=unrealized_label,
                        realized_pnl=realized_label,
                        total_pnl=total_label
                    ).set(1)

                    self._position_detail_series[key] = (
                        self.env,
                        strategy_label,
                        symbol_label,
                        side,
                        quantity_label,
                        avg_cost_label,
                        market_value_label,
                        unrealized_label,
                        realized_label,
                        total_label,
                    )

                    # 更新PnL指标
                    total_pnl = unrealized_pnl + realized_pnl
                    self.realtime_pnl.labels(
                        env=self.env,
                        strategy=strategy_label,
                        symbol=symbol_label
                    ).set(total_pnl)
                    
                    count += 1
            
            if count:
                logger.info("从数据库加载持仓快照并初始化指标", count=count)
            else:
                logger.info("数据库中暂无持仓快照")

        except Exception as e:
            logger.error("从数据库加载持仓快照失败", error=str(e))

    def _remove_position_detail_series(self, key: Tuple[str, str, str, str]) -> None:
        """移除持仓明细的旧序列，避免Prometheus中残留错误的标签值。"""

        existing = self._position_detail_series.pop(key, None)
        if existing:
            try:
                self.position_details.remove(*existing)
            except KeyError:
                pass

    async def _monitor_positions(self):
        """监控实时持仓更新"""
        # 启动时从数据库加载持仓快照
        self._load_positions_from_db()
        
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
                    avg_cost = float(payload.get('avg_cost', 0.0))
                    market_value = float(payload.get('market_value', 0.0))
                    unrealized_pnl = float(payload.get('unrealized_pnl', 0.0))
                    realized_pnl = float(payload.get('realized_pnl', 0.0))

                    symbol_label = self._label_value(symbol, default="unknown")
                    strategy_label = self._label_value(strategy, default="default")

                    # 更新持仓指标
                    side = "long" if quantity >= 0 else "short"
                    key = (self.env, strategy_label, symbol_label, side)
                    if quantity != 0:
                        self.position_sizes.labels(
                            env=self.env,
                            strategy=strategy_label,
                            symbol=symbol_label,
                            side=side
                        ).set(abs(quantity))

                        quantity_label = f"{abs(quantity):.0f}"
                        avg_cost_label = f"{abs(avg_cost):.2f}"
                        market_value_label = f"{abs(market_value):.2f}"
                        unrealized_label = f"{unrealized_pnl:.2f}"
                        realized_label = f"{realized_pnl:.2f}"
                        total_label = f"{(unrealized_pnl + realized_pnl):.2f}"

                        self._remove_position_detail_series(key)

                        # 一次性设置所有持仓明细字段
                        self.position_details.labels(
                            env=self.env,
                            strategy=strategy_label,
                            symbol=symbol_label,
                            side=side,
                            quantity=quantity_label,
                            avg_cost=avg_cost_label,
                            market_value=market_value_label,
                            unrealized_pnl=unrealized_label,
                            realized_pnl=realized_label,
                            total_pnl=total_label
                        ).set(1)

                        self._position_detail_series[key] = (
                            self.env,
                            strategy_label,
                            symbol_label,
                            side,
                            quantity_label,
                            avg_cost_label,
                            market_value_label,
                            unrealized_label,
                            realized_label,
                            total_label,
                        )
                    else:
                        # 持仓为0时清零并移除旧的明细标签
                        for stale_side in ("long", "short"):
                            self.position_sizes.labels(
                                env=self.env,
                                strategy=strategy_label,
                                symbol=symbol_label,
                                side=stale_side
                            ).set(0)
                            self._remove_position_detail_series(
                                (self.env, strategy_label, symbol_label, stale_side)
                            )

                    # 更新PnL指标
                    total_pnl = unrealized_pnl + realized_pnl
                    self.realtime_pnl.labels(
                        env=self.env,
                        strategy=strategy_label,
                        symbol=symbol_label
                    ).set(total_pnl)
                    
                    logger.debug(
                        "持仓指标已更新",
                        symbol=symbol,
                        strategy=strategy,
                        quantity=quantity,
                        avg_cost=avg_cost,
                        market_value=market_value,
                        unrealized_pnl=unrealized_pnl,
                        realized_pnl=realized_pnl,
                        total_pnl=total_pnl,
                    )
                    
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

                    self._update_portfolio_state_metrics(cash_balance, total_equity)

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
            await asyncio.to_thread(self._load_historical_signals)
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

    def _load_historical_signals(self) -> None:
        if not self.ch_client:
            return

        env = self.env

        # 聚合历史信号数量
        try:
            aggregate_rows = self.ch_client.execute(
                """
                SELECT
                    symbol,
                    strategy,
                    signal_type,
                    coalesce(model_version, 'unknown') AS model,
                    count() AS cnt
                FROM trading.signals_core
                WHERE env = %(env)s
                GROUP BY symbol, strategy, signal_type, model
                """,
                {"env": env},
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.warning("查询历史信号累计失败", error=str(exc))
            aggregate_rows = []

        for symbol, strategy, signal_type, model, count in aggregate_rows:
            symbol_label = self._label_value(symbol)
            strategy_label = self._label_value(strategy, default="default")
            signal_type_label = self._label_value(signal_type, default="unknown")
            model_label = self._label_value(model, default="unknown")

            labels = (env, symbol_label, strategy_label, signal_type_label, model_label)
            recorded = self._signal_counter_totals.get(labels, 0)
            if count > recorded:
                self.signals_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    strategy=labels[2],
                    signal_type=labels[3],
                    model=labels[4],
                ).inc(count - recorded)
                self._signal_counter_totals[labels] = count

        # 加载最近信号明细用于仪表盘补偿
        try:
            detail_rows = self.ch_client.execute(
                """
                SELECT
                    symbol,
                    strategy,
                    timestamp,
                    signal_type,
                    signal_strength,
                    target_position,
                    coalesce(model_version, 'unknown') AS model,
                    scores,
                    trace_id
                FROM trading.signals_core
                WHERE env = %(env)s
                ORDER BY timestamp DESC
                LIMIT 1000
                """,
                {"env": env},
            )
        except Exception as exc:  # pragma: no cover - defensive logging
            logger.warning("加载历史信号明细失败", error=str(exc))
            detail_rows = []

        for row in reversed(detail_rows):  # 从旧到新重放，保持时间顺序
            (
                symbol,
                strategy,
                ts,
                signal_type,
                signal_strength,
                target_position,
                model,
                scores_json,
                trace_id,
            ) = row

            symbol_label = self._label_value(symbol)
            strategy_label = self._label_value(strategy, default="default")
            signal_type_label = self._label_value(signal_type, default="unknown")
            model_label = self._label_value(model, default="unknown")

            score_value: Optional[float] = None
            if scores_json:
                try:
                    scores_obj = json.loads(scores_json)
                    if isinstance(scores_obj, dict) and "score" in scores_obj:
                        score_value = scores_obj["score"]
                except Exception:
                    score_value = None
            if score_value is None and isinstance(signal_strength, (int, float)):
                score_value = float(signal_strength)

            try:
                signal_strength_value = float(signal_strength) if signal_strength is not None else 0.0
            except Exception:
                signal_strength_value = 0.0
            try:
                target_position_value = float(target_position) if target_position is not None else 0.0
            except Exception:
                target_position_value = 0.0
            score_str = f"{(score_value or 0.0):.4f}"
            strength_str = f"{signal_strength_value:.4f}"
            target_position_str = f"{target_position_value:.4f}"

            try:
                if isinstance(ts, datetime):
                    event_dt = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
                elif isinstance(ts, str) and ts:
                    text = ts.strip().replace("Z", "+00:00")
                    event_dt = datetime.fromisoformat(text)
                    if event_dt.tzinfo is None:
                        event_dt = event_dt.replace(tzinfo=timezone.utc)
                else:
                    event_dt = datetime.now(timezone.utc)
            except Exception:
                event_dt = datetime.now(timezone.utc)

            event_ms = int(event_dt.timestamp() * 1000)

            self.signals_event_time.labels(
                env=env,
                symbol=symbol_label,
                strategy=strategy_label,
                signal_type=signal_type_label,
                model=model_label,
                score=score_str,
                signal_strength=strength_str,
                target_position=target_position_str,
                trace_id=self._label_value(trace_id, default="unknown"),
            ).set(event_ms)

            if isinstance(score_value, (int, float)):
                try:
                    score_float = float(score_value)
                    self.signal_scores.labels(
                        env=env,
                        symbol=symbol_label,
                        strategy=strategy_label,
                        model=model_label,
                    ).observe(score_float)
                except Exception:
                    pass

            try:
                self.signal_strength.labels(
                    env=env,
                    symbol=symbol_label,
                    strategy=strategy_label,
                ).observe(signal_strength_value)
            except Exception:
                pass

            naive_dt = event_dt.replace(tzinfo=None)
            signal_record = {
                "symbol": symbol_label,
                "strategy": strategy_label,
                "trace_id": self._label_value(trace_id, default="unknown"),
                "timestamp": naive_dt,
                "score": score_value or 0.0,
                "strength": signal_strength_value,
                "signal_type": signal_type_label,
            }
            self.signal_buffer.append(signal_record)
            self._latest_signal_timestamp = max(
                self._latest_signal_timestamp or naive_dt, naive_dt
            )

    def _refresh_persisted_metrics(self) -> None:
        """从 ClickHouse 查询最新订单/成交/持仓快照并更新指标"""

        env = self.env

        # 订单累计
        try:
            order_rows = self.ch_client.execute(
                """
                SELECT
                    symbol,
                    side,
                    order_type,
                    strategy,
                    uniqExact(client_oid) AS cnt
                FROM trading.orders_unified_core
                WHERE env = %(env)s AND account_id = %(account_id)s
                GROUP BY symbol, side, order_type, strategy
                """,
                {"env": env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询订单持久化数据失败", error=str(exc))
            order_rows = []

        for symbol, side, order_type, strategy, count in order_rows:
            symbol_label = self._label_value(symbol)
            side_label = self._label_value(side)
            order_type_label = self._label_value(order_type, default="market")
            strategy_label = self._label_value(strategy, default="default")
            status_label = "created"

            labels = (
                env,
                symbol_label,
                side_label,
                order_type_label,
                strategy_label,
                status_label,
            )
            recorded = self._order_counter_totals.get(labels, 0)
            if count > recorded:
                self.orders_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    side=labels[2],
                    order_type=labels[3],
                    strategy=labels[4],
                    status=labels[5],
                ).inc(count - recorded)
                self._order_counter_totals[labels] = count

        # 成交累计
        try:
            fill_rows = self.ch_client.execute(
                """
                SELECT
                    symbol,
                    side,
                    strategy,
                    uniqExact(
                        coalesce(
                            nullIf(fill_id, ''),
                            concat(
                                client_oid,
                                '_',
                                toString(fill_time),
                                '_',
                                toString(fill_price),
                                '_',
                                toString(fill_quantity)
                            )
                        )
                    ) AS cnt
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
            symbol_label = self._label_value(symbol)
            side_label = self._label_value(side)
            strategy_label = self._label_value(strategy, default="default")

            labels = (env, symbol_label, side_label, strategy_label)
            recorded = self._fill_counter_totals.get(labels, 0)
            if count > recorded:
                self.fills_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    side=labels[2],
                    strategy=labels[3],
                ).inc(count - recorded)
                self._fill_counter_totals[labels] = count

        # 风控拦截累计
        try:
            risk_rows = self.ch_client.execute(
                """
                SELECT
                    symbol,
                    strategy,
                    reason_code,
                    uniqExact(
                        coalesce(
                            nullIf(event_id, ''),
                            concat(
                                toString(event_time),
                                '_',
                                coalesce(reason_code, ''),
                                '_',
                                coalesce(trace_id, ''),
                                '_',
                                coalesce(symbol, ''),
                                '_',
                                coalesce(strategy, '')
                            )
                        )
                    ) AS cnt
                FROM trading.risk_events
                WHERE env = %(env)s AND account_id = %(account_id)s
                GROUP BY symbol, strategy, reason_code
                """,
                {"env": env, "account_id": self.account_id},
            )
        except Exception as exc:  # pragma: no cover - 仅日志
            logger.warning("查询风控事件数据失败", error=str(exc))
            risk_rows = []

        for symbol, strategy, reason_code, count in risk_rows:
            symbol_label = self._label_value(symbol)
            strategy_label = self._label_value(strategy, default="default")
            normalized_code = normalize_reason_code(reason_code)
            reason_display = translate_reason_code(normalized_code, original_text=reason_code)
            reason_label = self._label_value(reason_display, default="未知原因")

            labels = (env, symbol_label, strategy_label, reason_label)
            recorded = self._risk_counter_totals.get(labels, 0)
            if count > recorded:
                self.risk_blocks_total.labels(
                    env=labels[0],
                    symbol=labels[1],
                    strategy=labels[2],
                    block_reason=labels[3],
                ).inc(count - recorded)
                self._risk_counter_totals[labels] = count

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
        active_detail_labels: Set[Tuple[str, str, str, str]] = set()
        if latest_position_ts:
            try:
                position_rows = self.ch_client.execute(
                    """
                    SELECT symbol, strategy, quantity, avg_cost, market_value, unrealized_pnl, realized_pnl, total_pnl
                    FROM trading.positions_snapshot
                    WHERE env = %(env)s AND account_id = %(account_id)s AND timestamp = %(ts)s
                    """,
                    {"env": env, "account_id": self.account_id, "ts": latest_position_ts},
                )
            except Exception as exc:  # pragma: no cover - 仅日志
                logger.warning("查询持仓快照失败", error=str(exc))
                position_rows = []

            for (
                symbol,
                strategy,
                quantity,
                avg_cost,
                market_value,
                unrealized_pnl,
                realized_pnl,
                total_pnl,
            ) in position_rows:
                symbol_label = self._label_value(symbol)
                strategy_label = self._label_value(strategy, default="default")
                qty = float(quantity or 0.0)
                side_label = "long" if qty >= 0 else "short"
                key = (env, strategy_label, symbol_label, side_label)
                if qty != 0:
                    active_labels.add(key)
                    self.position_sizes.labels(
                        env=env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                        side=side_label,
                    ).set(abs(qty))

                    qty_val = abs(qty)
                    avg_cost_val = abs(float(avg_cost or 0.0))
                    market_value_val = abs(float(market_value or 0.0))
                    unrealized_pnl_val = float(unrealized_pnl or 0.0)
                    realized_pnl_val = float(realized_pnl or 0.0)
                    total_pnl_value = total_pnl
                    if total_pnl_value is None:
                        total_pnl_value = unrealized_pnl_val + realized_pnl_val
                    total_pnl_value = float(total_pnl_value or 0.0)

                    self._remove_position_detail_series(key)

                    quantity_label = f"{qty_val:.0f}"
                    avg_cost_label = f"{avg_cost_val:.2f}"
                    market_value_label = f"{market_value_val:.2f}"
                    unrealized_label = f"{unrealized_pnl_val:.2f}"
                    realized_label = f"{realized_pnl_val:.2f}"
                    total_label = f"{total_pnl_value:.2f}"

                    # 一次性设置所有持仓明细字段
                    self.position_details.labels(
                        env=env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                        side=side_label,
                        quantity=quantity_label,
                        avg_cost=avg_cost_label,
                        market_value=market_value_label,
                        unrealized_pnl=unrealized_label,
                        realized_pnl=realized_label,
                        total_pnl=total_label,
                    ).set(1)

                    self._position_detail_series[key] = (
                        env,
                        strategy_label,
                        symbol_label,
                        side_label,
                        quantity_label,
                        avg_cost_label,
                        market_value_label,
                        unrealized_label,
                        realized_label,
                        total_label,
                    )

                    pnl_value = total_pnl_value
                    self.realtime_pnl.labels(
                        env=env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                    ).set(pnl_value)
                    active_pnl_labels.add((env, strategy_label, symbol_label))
                    active_detail_labels.add(key)
                else:
                    # 持仓已归零，确保移除可能存在的长短方向明细
                    self._remove_position_detail_series((env, strategy_label, symbol_label, "long"))
                    self._remove_position_detail_series((env, strategy_label, symbol_label, "short"))

                    self.realtime_pnl.labels(
                        env=env,
                        strategy=strategy_label,
                        symbol=symbol_label,
                    ).set(float(total_pnl or 0.0))
                    active_pnl_labels.add((env, strategy_label, symbol_label))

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

        stale_detail_labels = self._position_detail_labels - active_detail_labels
        for label in stale_detail_labels:
            self._remove_position_detail_series(label)
        self._position_detail_labels = active_detail_labels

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
                SELECT cash_balance, total_equity, total_pnl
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
            cash_balance, total_equity, total_pnl = account_rows[0]
            self.account_state.labels(env=env, metric="cash_balance").set(float(cash_balance or 0.0))
            self.account_state.labels(env=env, metric="total_equity").set(float(total_equity or 0.0))
            self.account_state.labels(env=env, metric="total_pnl").set(float(total_pnl or 0.0))
            self._update_portfolio_state_metrics(float(cash_balance or 0.0), float(total_equity or 0.0))

    def _update_portfolio_state_metrics(self, cash_balance: float, total_equity: float) -> None:
        """根据账户资产情况更新敞口、仓位、现金比例等指标"""

        equity = float(total_equity or 0.0)
        cash = float(cash_balance or 0.0)

        if equity > self._peak_equity:
            self._peak_equity = equity

        # 现金比例
        if equity > 0:
            cash_ratio = cash / equity
        else:
            cash_ratio = 1.0 if cash >= 0 else 0.0
        cash_ratio_pct = max(0.0, min(cash_ratio * 100.0, 200.0))
        self.portfolio_cash_ratio.labels(env=self.env).set(cash_ratio_pct)

        # 仓位占用与风险敞口
        if equity > 0:
            position_ratio = max(0.0, (equity - cash) / equity)
        else:
            position_ratio = 0.0

        # 允许适度杠杆展示
        position_usage_pct = max(0.0, min(position_ratio * 100.0, 300.0))
        self.portfolio_utilization.labels(env=self.env).set(position_usage_pct)

        risk_limit = max(float(getattr(self.config.risk, 'max_position_total', 1.0)), 1e-6)
        relative_pct = min(position_ratio / risk_limit * 100.0 if risk_limit > 0 else 0.0, 300.0)

        self.risk_exposure.labels(
            env=self.env,
            strategy='portfolio',
            exposure_type='gross_utilization_pct'
        ).set(position_usage_pct)
        self.risk_exposure.labels(
            env=self.env,
            strategy='portfolio',
            exposure_type='relative_limit_pct'
        ).set(relative_pct)

        # 当前回撤
        peak_equity = max(self._peak_equity, 0.0)
        if peak_equity > 0:
            drawdown_pct = max(0.0, min((peak_equity - equity) / peak_equity * 100.0, 100.0))
        else:
            drawdown_pct = 0.0
        self.portfolio_drawdown.labels(env=self.env).set(drawdown_pct)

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
