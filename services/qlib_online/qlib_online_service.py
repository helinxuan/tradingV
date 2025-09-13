"""Qlib Online 在线推理服务"""
import asyncio
import pickle
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Set
from pathlib import Path
import pandas as pd
import numpy as np
import structlog
from clickhouse_driver import Client as ClickHouseClient

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope

logger = structlog.get_logger()


class QlibOnlineService:
    """
    Qlib 在线推理服务
    
    功能：
    1. 订阅 clock 和 market 事件
    2. 实时特征计算
    3. 多模型融合推理
    4. 信号生成和过滤
    """
    
    def __init__(self, config: TradingConfig, strategy_name: str = "momentum"):
        self.config = config
        self.strategy_name = strategy_name
        
        # Kafka 客户端
        self.producer = AsyncProducer(config)
        self.clock_consumer: Optional[AsyncConsumer] = None
        self.market_consumer: Optional[AsyncConsumer] = None
        
        # ClickHouse 客户端
        self.ch_client = ClickHouseClient(
            host=config.env.clickhouse_host,
            port=config.env.clickhouse_port,
            database=config.env.clickhouse_database,
            user=config.env.clickhouse_user,
            password=config.env.clickhouse_password
        )
        
        # 模型管理
        self.models: Dict[str, Any] = {}
        self.model_configs: Dict[str, Dict] = {}
        self.ensemble_weights: Dict[str, float] = {}
        
        # 特征缓存
        self.feature_cache: Dict[str, pd.DataFrame] = {}
        self.lookback_minutes = 60  # 特征计算回看窗口
        
        # 信号管理
        self.last_signals: Dict[str, Dict] = {}
        self.signal_cooldown: Dict[str, datetime] = {}
        self.cooldown_minutes = 5
        
        # 黑名单
        self.blacklist: Set[str] = set()
        
        # 阈值配置
        self.signal_threshold = 0.6
        self.position_limits = {
            "max_single": 0.2,
            "max_total": 0.95
        }
        
        logger.info("Qlib online service initialized",
                   strategy=strategy_name)
    
    async def start(self):
        """启动服务"""
        await self.producer.start()
        
        # 加载模型
        await self._load_models()
        
        # 启动消费者
        await self._start_consumers()
        
        logger.info("Qlib online service started")
    
    async def stop(self):
        """停止服务"""
        if self.clock_consumer:
            await self.clock_consumer.stop()
        if self.market_consumer:
            await self.market_consumer.stop()
        
        await self.producer.stop()
        self.ch_client.disconnect()
        
        logger.info("Qlib online service stopped")
    
    async def _load_models(self):
        """加载模型"""
        model_dir = Path("models") / self.strategy_name
        
        # 加载主模型
        main_model_path = model_dir / "main_model.pkl"
        if main_model_path.exists():
            with open(main_model_path, "rb") as f:
                self.models["main"] = pickle.load(f)
                logger.info("Main model loaded", path=str(main_model_path))
        
        # 加载辅助模型
        for model_file in model_dir.glob("*.pkl"):
            if model_file.name != "main_model.pkl":
                model_name = model_file.stem
                with open(model_file, "rb") as f:
                    self.models[model_name] = pickle.load(f)
                    logger.info(f"Model {model_name} loaded")
        
        # 加载模型配置
        config_path = model_dir / "model_config.json"
        if config_path.exists():
            import json
            with open(config_path, "r") as f:
                self.model_configs = json.load(f)
        
        # 设置融合权重
        self.ensemble_weights = {
            "main": 0.6,
            "trend": 0.2,
            "volume": 0.2
        }
    
    async def _start_consumers(self):
        """启动消费者"""
        # Clock 消费者
        self.clock_consumer = AsyncConsumer(
            self.config,
            [self.config.kafka_topics.clock],
            f"qlib_online_{self.strategy_name}",
            self._handle_clock_event
        )
        await self.clock_consumer.start()
        
        # Market 消费者
        market_topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='market'
        )
        self.market_consumer = AsyncConsumer(
            self.config,
            [market_topic],
            f"qlib_online_market_{self.strategy_name}",
            self._handle_market_event
        )
        await self.market_consumer.start()
    
    async def _handle_clock_event(self, envelope: MessageEnvelope):
        """处理时钟事件 - 触发推理"""
        try:
            clock_data = envelope.payload
            minute = datetime.fromisoformat(clock_data['minute'])
            
            logger.info("Clock event received", minute=minute.isoformat())
            
            # 获取活跃股票列表
            symbols = await self._get_active_symbols()
            
            # 批量推理
            signals = await self._batch_inference(symbols, minute)
            
            # 发送信号
            for signal in signals:
                await self._send_signal(signal)
            
            logger.info(f"Generated {len(signals)} signals", minute=minute.isoformat())
            
        except Exception as e:
            logger.error("Failed to handle clock event", error=str(e))
    
    async def _handle_market_event(self, envelope: MessageEnvelope):
        """处理市场数据事件 - 更新缓存"""
        try:
            market_data = envelope.payload
            symbol = market_data['symbol']
            
            # 更新特征缓存
            if symbol not in self.feature_cache:
                self.feature_cache[symbol] = pd.DataFrame()
            
            # 添加新数据
            new_row = pd.DataFrame([market_data])
            new_row['timestamp'] = pd.to_datetime(new_row['timestamp'])
            self.feature_cache[symbol] = pd.concat([
                self.feature_cache[symbol],
                new_row
            ], ignore_index=True)
            
            # 清理过期数据
            cutoff_time = datetime.utcnow() - timedelta(minutes=self.lookback_minutes * 2)
            self.feature_cache[symbol] = self.feature_cache[symbol][
                self.feature_cache[symbol]['timestamp'] > cutoff_time
            ]
            
        except Exception as e:
            logger.error("Failed to handle market event", error=str(e))
    
    async def _get_active_symbols(self) -> List[str]:
        """获取活跃股票列表"""
        # 从缓存中获取有数据的股票
        symbols = list(self.feature_cache.keys())
        
        # 过滤黑名单
        symbols = [s for s in symbols if s not in self.blacklist]
        
        return symbols
    
    async def _batch_inference(self, symbols: List[str], minute: datetime) -> List[Dict]:
        """批量推理"""
        signals = []
        
        for symbol in symbols:
            try:
                # 检查冷却期
                if self._is_in_cooldown(symbol):
                    continue
                
                # 计算特征
                features = await self._calculate_features(symbol, minute)
                if features is None:
                    continue
                
                # 多模型推理
                predictions = {}
                for model_name, model in self.models.items():
                    if model is not None:
                        pred = model.predict(features.values.reshape(1, -1))[0]
                        predictions[model_name] = pred
                
                # 融合预测
                final_score = self._ensemble_predictions(predictions)
                
                # 生成信号
                if abs(final_score) > self.signal_threshold:
                    signal = self._create_signal(
                        symbol, minute, final_score, predictions, features
                    )
                    signals.append(signal)
                    
            except Exception as e:
                logger.error(f"Failed to process {symbol}", error=str(e))
        
        return signals
    
    async def _calculate_features(self, symbol: str, minute: datetime) -> Optional[pd.DataFrame]:
        """计算特征"""
        if symbol not in self.feature_cache:
            return None
        
        df = self.feature_cache[symbol].copy()
        
        if len(df) < 20:  # 需要至少20个数据点
            return None
        
        # 计算技术指标特征
        features = pd.DataFrame()
        
        # 价格特征
        features['returns_1'] = df['close'].pct_change(1).iloc[-1]
        features['returns_5'] = df['close'].pct_change(5).iloc[-1]
        features['returns_20'] = df['close'].pct_change(20).iloc[-1]
        
        # 移动平均
        features['ma_5'] = df['close'].rolling(5).mean().iloc[-1]
        features['ma_20'] = df['close'].rolling(20).mean().iloc[-1]
        features['ma_ratio'] = features['ma_5'] / features['ma_20']
        
        # 成交量特征
        features['volume_ratio'] = df['volume'].iloc[-1] / df['volume'].rolling(20).mean().iloc[-1]
        features['vwap_ratio'] = df['vwap'].iloc[-1] / df['close'].iloc[-1]
        
        # 波动率
        features['volatility'] = df['close'].pct_change().rolling(20).std().iloc[-1]
        
        # RSI
        delta = df['close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(14).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(14).mean()
        rs = gain / loss
        features['rsi'] = (100 - 100 / (1 + rs)).iloc[-1]
        
        # 填充缺失值
        features = features.fillna(0)
        
        return features
    
    def _ensemble_predictions(self, predictions: Dict[str, float]) -> float:
        """融合多模型预测"""
        final_score = 0.0
        total_weight = 0.0
        
        for model_name, pred in predictions.items():
            weight = self.ensemble_weights.get(model_name, 0.1)
            final_score += pred * weight
            total_weight += weight
        
        if total_weight > 0:
            final_score /= total_weight
        
        return final_score
    
    def _create_signal(
        self,
        symbol: str,
        minute: datetime,
        score: float,
        predictions: Dict,
        features: pd.DataFrame
    ) -> Dict:
        """创建信号"""
        signal_type = "long" if score > 0 else "short"
        
        # 计算目标仓位
        target_position = min(
            abs(score) * 0.3,  # 基于信号强度
            self.position_limits["max_single"]
        )
        
        signal = {
            "strategy": self.strategy_name,
            "symbol": symbol,
            "timestamp": minute.isoformat(),
            "signal_type": signal_type,
            "signal_strength": abs(score),
            "target_position": target_position if score > 0 else -target_position,
            "model_version": "v1.0.0",
            "features": features.to_dict('records')[0] if not features.empty else {},
            "scores": predictions
        }
        
        # 更新最后信号
        self.last_signals[symbol] = signal
        
        # 设置冷却期
        self.signal_cooldown[symbol] = minute + timedelta(minutes=self.cooldown_minutes)
        
        return signal
    
    def _is_in_cooldown(self, symbol: str) -> bool:
        """检查是否在冷却期"""
        if symbol not in self.signal_cooldown:
            return False
        
        return datetime.utcnow() < self.signal_cooldown[symbol]
    
    async def _send_signal(self, signal: Dict):
        """发送信号到 Kafka"""
        topic = self.config.kafka_topics.format(
            env=self.config.env.env,
            topic_type='signals',
            strategy=self.strategy_name
        )
        
        await self.producer.send_message(
            topic=topic,
            payload=signal,
            key=signal['symbol'],
            source="qlib_online"
        )
        
        logger.info("Signal sent",
                   symbol=signal['symbol'],
                   type=signal['signal_type'],
                   strength=signal['signal_strength'])


async def main():
    """主函数"""
    config = TradingConfig.load()
    config.service.name = "qlib_online"
    
    service = QlibOnlineService(config, strategy_name="momentum")
    
    try:
        await service.start()
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutting down Qlib online service...")
        await service.stop()


if __name__ == "__main__":
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer()
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    asyncio.run(main())