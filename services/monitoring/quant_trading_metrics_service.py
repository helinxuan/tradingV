#!/usr/bin/env python3
"""
量化交易业务监控服务
监控信号生成、订单执行、成交处理等核心业务指标
提供完整的量化交易系统可观测性
"""

import asyncio
import json
import time
import aiohttp
from datetime import datetime, timedelta
from collections import defaultdict, deque
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Any

import structlog
from aiokafka import AIOKafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, Info, start_http_server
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
        
        # 时间序列数据
        self.signal_buffer = deque(maxlen=1000)
        self.order_buffer = deque(maxlen=1000)
        self.fill_buffer = deque(maxlen=1000)
        self.performance_buffer = deque(maxlen=100)
        
        # 服务健康检查
        self.service_health = {}
        self.services = {
            "clock": "http://localhost:8001/health",
            "qlib_online": "http://localhost:8003/health",
            "decision_engine": "http://localhost:8004/health",
            "tiger_adapter": "http://localhost:8005/health"
        }
        
        # Kafka topics
        self.topics = {
            "signals": f"signals.{env}.v1.momentum",
            "orders": f"orders.unified.{env}.v1.core",
            "fills": f"fills.{env}.v1.core",
            "market_data": f"market.{env}.v1"
        }
        
        self.consumers = {}
        
    def _setup_prometheus_metrics(self):
        """设置Prometheus指标"""
        
        # === 信号相关指标 ===
        self.signals_total = Counter(
            'quant_signals_total',
            'Total trading signals generated',
            ['env', 'symbol', 'strategy', 'signal_type', 'model']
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
        
        # === 订单执行指标 ===
        self.orders_total = Counter(
            'quant_orders_total',
            'Total orders generated',
            ['env', 'symbol', 'side', 'order_type', 'strategy', 'status']
        )
        
        self.fills_total = Counter(
            'quant_fills_total',
            'Total fills received',
            ['env', 'symbol', 'side', 'strategy']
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
            ['env', 'strategy', 'symbol']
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
        
        # 启动所有监控任务
        tasks = [
            asyncio.create_task(self._monitor_signals()),
            asyncio.create_task(self._monitor_orders()),
            asyncio.create_task(self._monitor_fills()),
            asyncio.create_task(self._monitor_market_data()),
            asyncio.create_task(self._monitor_services()),
            asyncio.create_task(self._update_derived_metrics()),
            asyncio.create_task(self._log_periodic_summary())
        ]
        
        try:
            await asyncio.gather(*tasks)
        except KeyboardInterrupt:
            logger.info("收到停止信号，正在关闭监控服务")
        finally:
            await self._cleanup()

    async def _monitor_signals(self):
        """监控交易信号 - 包含模型预测和策略信号"""
        consumer = AIOKafkaConsumer(
            self.topics["signals"],
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'comprehensive_metrics_signals_{int(time.time())}',
            auto_offset_reset='latest',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        self.consumers['signals'] = consumer
        
        try:
            await consumer.start()
            logger.info("开始监控交易信号", topic=self.topics["signals"])
            
            async for message in consumer:
                try:
                    signal_data = message.value
                    payload = signal_data.get('payload', signal_data)
                    
                    # 基础信号信息
                    symbol = payload.get('symbol', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    signal_type = payload.get('signal_type', payload.get('direction', 'unknown'))
                    score = payload.get('score', 0.0)
                    strength = payload.get('signal_strength', payload.get('strength', 0.0))
                    
                    # 更新基础信号指标
                    model_name = payload.get('model_name', 'unknown')
                    self.signals_total.labels(
                        env=self.env,
                        symbol=symbol,
                        strategy=strategy,
                        signal_type=signal_type,
                        model=model_name
                    ).inc()
                    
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
                    
                    # 缓存信号用于延迟计算
                    signal_record = {
                        'symbol': symbol,
                        'strategy': strategy,
                        'client_signal_id': payload.get('client_signal_id'),
                        'timestamp': datetime.now(),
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
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'comprehensive_metrics_orders_{int(time.time())}',
            auto_offset_reset='latest',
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
                    
                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    status = payload.get('status', 'unknown')
                    order_type = payload.get('order_type', 'market')
                    client_signal_id = payload.get('client_signal_id')
                    
                    # 订单统计
                    self.orders_total.labels(
                        env=self.env,
                        symbol=symbol,
                        side=side,
                        order_type=order_type,
                        strategy=strategy,
                        status=status
                    ).inc()
                    
                    # 新订单处理
                    if status in ['pending', 'new', None]:
                        # 计算执行延迟
                        if client_signal_id:
                            self._calculate_execution_latency(client_signal_id, symbol, strategy)
                        
                        # 更新策略统计
                        self.strategy_metrics[strategy].orders_placed += 1
                        
                        # 缓存订单
                        order_record = {
                            'symbol': symbol,
                            'side': side,
                            'strategy': strategy,
                            'client_oid': payload.get('client_oid'),
                            'timestamp': datetime.now(),
                            'quantity': payload.get('quantity', 0)
                        }
                        self.order_buffer.append(order_record)
                        
                        # 更新符号活动
                        self.symbol_activity[symbol]['orders'] += 1
                    
                    # 风控拦截处理
                    elif status == 'rejected':
                        reason = payload.get('reject_reason', 'unknown')
                        self.risk_blocks_total.labels(
                            env=self.env,
                            symbol=symbol,
                            strategy=strategy,
                            block_reason=reason
                        ).inc()
                        
                        self.strategy_metrics[strategy].risk_blocks += 1
                        
                        logger.info("订单被风控拦截",
                                  symbol=symbol,
                                  strategy=strategy,
                                  reason=reason)
                    
                    logger.debug("处理订单消息",
                               symbol=symbol,
                               side=side,
                               strategy=strategy,
                               status=status)
                    
                except Exception as e:
                    logger.error("处理订单消息时出错", error=str(e))
                    
        except Exception as e:
            logger.error("订单监控出错", error=str(e))

    async def _monitor_fills(self):
        """监控成交执行"""
        consumer = AIOKafkaConsumer(
            self.topics["fills"],
            bootstrap_servers=['192.168.0.3:9092'],
            group_id=f'comprehensive_metrics_fills_{int(time.time())}',
            auto_offset_reset='latest',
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
                    
                    symbol = payload.get('symbol', 'unknown')
                    side = payload.get('side', 'unknown')
                    strategy = payload.get('strategy', 'unknown')
                    fill_price = payload.get('fill_price', 0.0)
                    fill_quantity = payload.get('fill_quantity', 0.0)
                    
                    # 成交统计
                    self.fills_total.labels(
                        env=self.env,
                        symbol=symbol,
                        side=side,
                        strategy=strategy
                    ).inc()
                    
                    # 更新策略统计
                    self.strategy_metrics[strategy].fills_received += 1
                    
                    # 更新符号活动
                    self.symbol_activity[symbol]['fills'] += 1
                    
                    # 缓存成交记录
                    fill_record = {
                        'symbol': symbol,
                        'side': side,
                        'strategy': strategy,
                        'timestamp': datetime.now(),
                        'price': fill_price,
                        'quantity': fill_quantity
                    }
                    self.fill_buffer.append(fill_record)
                    
                    logger.debug("处理成交",
                               symbol=symbol,
                               side=side,
                               strategy=strategy,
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
                    bootstrap_servers=['192.168.0.3:9092'],
                    group_id=f'comprehensive_metrics_market_{int(time.time())}',
                    auto_offset_reset='latest',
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
                
                await asyncio.sleep(30)  # 每30秒检查一次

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
                
                # 更新活跃符号数量
                active_symbols_count = len([s for s, activity in self.symbol_activity.items() 
                                          if activity['signals'] > 0])
                self.symbols_active.labels(
                    env=self.env,
                    strategy='all'
                ).set(active_symbols_count)
                
            except Exception as e:
                logger.error("更新衍生指标时出错", error=str(e))

    def _calculate_execution_latency(self, client_signal_id: str, symbol: str, strategy: str):
        """计算执行延迟"""
        now = datetime.now()
        for signal in reversed(self.signal_buffer):
            if signal.get('client_signal_id') == client_signal_id:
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
