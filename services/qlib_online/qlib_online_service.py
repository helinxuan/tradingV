"""Qlib Online 在线推理服务"""
import asyncio
import pickle
import sys
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any, Set
from pathlib import Path
import pandas as pd
import numpy as np
import structlog
from clickhouse_driver import Client as ClickHouseClient

# 添加项目根目录到路径
sys.path.append(str(Path(__file__).parent.parent.parent))

# 添加模型路径以便导入模型类
model_path = Path(__file__).parent.parent.parent / "models" / "momentum"
sys.path.append(str(model_path))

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
        self.cooldown_minutes = 1
        
        # 黑名单
        self.blacklist: Set[str] = set()
        
        # 阈值配置（恢复默认）
        self.signal_threshold = 0.02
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
        """加载预训练模型 - 支持Qlib标准模型格式"""
        try:
            model_dir = Path("models") / self.strategy_name
            
            if not model_dir.exists():
                logger.warning(f"Model directory not found: {model_dir}")
                return
            
            # 初始化模型相关属性
            self.scaler = None
            self.feature_config = None
            
            # 1. 尝试加载最新版本模型
            version_dirs = [d for d in model_dir.glob("v*") if d.is_dir()]
            if version_dirs:
                # 使用最新版本
                latest_version = sorted(version_dirs)[-1]
                logger.info(f"🔍 检测到版本化模型目录: {latest_version}")
                await self._load_versioned_models(latest_version)
            else:
                # 2. 回退到传统模型加载
                logger.info("🔍 使用传统模型加载方式")
                await self._load_legacy_models(model_dir)
            
            logger.info(f"Loaded {len(self.models)} models", 
                       models=list(self.models.keys()))
        except Exception as e:
            logger.error("Failed to load models", error=str(e))
            # 不抛出异常，允许服务继续运行
    
    async def _load_versioned_models(self, version_dir: Path):
        """加载版本化模型"""
        try:
            # 1. 加载元数据
            meta_path = version_dir / "meta.json"
            if meta_path.exists():
                import json
                with open(meta_path, 'r') as f:
                    meta = json.load(f)
                
                # 更新阈值配置
                if 'threshold' in meta:
                    self.signal_threshold = meta['threshold']
                    logger.info(f"📊 从模型元数据更新阈值: {self.signal_threshold}")
            else:
                meta = {}
            
            # 2. 加载特征配置
            feature_config_path = version_dir / "feature_config.json"
            if feature_config_path.exists():
                import json
                with open(feature_config_path, 'r') as f:
                    self.feature_config = json.load(f)
                logger.info("✅ 特征配置加载成功")
            
            # 3. 加载标准化器
            scaler_path = version_dir / "scaler.pkl"
            if scaler_path.exists():
                loop = asyncio.get_event_loop()
                self.scaler = await loop.run_in_executor(None, self._load_pickle_file, scaler_path)
                logger.info("✅ 标准化器加载成功")
            
            # 4. 加载模型文件
            for model_file in version_dir.glob("*_model.pkl"):
                model_name = model_file.stem
                try:
                    loop = asyncio.get_event_loop()
                    model = await loop.run_in_executor(None, self._load_pickle_file, model_file)
                    
                    # 从元数据获取权重
                    weight = 0.5  # 默认权重
                    if meta and 'models' in meta and model_name in meta['models']:
                        weight = meta['models'][model_name].get('weight', 0.5)
                    
                    self.models[model_name] = model
                    self.ensemble_weights[model_name] = weight
                    logger.info(f"✅ 版本化模型加载成功: {model_name} (权重: {weight})")
                    
                except Exception as e:
                    logger.error(f"❌ 版本化模型加载失败 {model_name}: {e}")
                    
        except Exception as e:
            logger.error(f"❌ 版本化模型加载异常: {e}")
    
    async def _load_legacy_models(self, model_dir: Path):
        """加载传统模型格式"""
        # 加载主模型
        main_model_path = model_dir / "main_model.pkl"
        if main_model_path.exists():
            loop = asyncio.get_event_loop()
            self.models["main"] = await loop.run_in_executor(
                None, self._load_pickle_file, main_model_path
            )
            logger.info("Main model loaded", path=str(main_model_path))
        else:
            logger.warning(f"Main model not found: {main_model_path}")
        
        # 加载辅助模型
        for model_file in model_dir.glob("*.pkl"):
            if model_file.name != "main_model.pkl":
                model_name = model_file.stem
                self.models[model_name] = await loop.run_in_executor(
                    None, self._load_pickle_file, model_file
                )
                logger.info(f"Model {model_name} loaded")
        
        # 加载模型配置
        config_path = model_dir / "model_config.json"
        if config_path.exists():
            import json
            with open(config_path, "r") as f:
                self.model_configs = json.load(f)
            logger.info("Model configs loaded")
        
        # 设置融合权重
        self.ensemble_weights = {
            "main": 0.6,
            "trend_model": 0.2,
            "volume_model": 0.2
        }
    
    def _load_pickle_file(self, file_path: Path):
        """在同步环境中加载pickle文件"""
        with open(file_path, "rb") as f:
            return pickle.load(f)
    
    async def _start_consumers(self):
        """启动消费者"""
        print("开始启动消费者...")
        
        # Clock 消费者
        clock_topic = f"clock.{self.config.env.env}.v1"
        print(f"启动Clock消费者，topic: {clock_topic}")
        self.clock_consumer = AsyncConsumer(
            self.config,
            [clock_topic],
            f"qlib_online_{self.strategy_name}",
            self._handle_clock_event
        )
        await self.clock_consumer.start()
        print("Clock消费者启动成功")
        logger.info("Clock consumer started", topic=clock_topic)
        
        # Market 消费者  
        market_topic = f"market.{self.config.env.env}.v1"
        print(f"启动Market消费者，topic: {market_topic}")
        self.market_consumer = AsyncConsumer(
            self.config,
            [market_topic],
            f"qlib_online_market_{self.strategy_name}",
            self._handle_market_event
        )
        await self.market_consumer.start()
        print("Market消费者启动成功")
        logger.info("Market consumer started", topic=market_topic)
    
    async def _handle_clock_event(self, envelope: MessageEnvelope):
        """处理时钟事件 - 触发推理"""
        try:
            print(f"🕐🕐🕐 收到时钟事件: {envelope.payload}")
            print(f"🕐🕐🕐 完整envelope: {envelope}")
            logger.info("收到时钟事件", payload=envelope.payload)
            
            # envelope.payload 就是实际的时钟数据（已经是payload内容）
            clock_data = envelope.payload
            event_type = clock_data.get('event_type', 'unknown')
            
            print(f"🕐🕐🕐 时钟事件类型: {event_type}")
            
            # 只在 minute_close 事件时触发推理
            if event_type != 'minute_close':
                print(f"🕐🕐🕐 跳过非minute_close事件: {event_type}")
                return
            
            minute = datetime.now(timezone.utc)  # 统一使用UTC有时区
            if 'minute' in clock_data:
                try:
                    minute = datetime.fromisoformat(clock_data['minute'])
                    # 统一转换为UTC有时区
                    if minute.tzinfo is None:
                        minute = minute.replace(tzinfo=timezone.utc)
                    else:
                        minute = minute.astimezone(timezone.utc)
                except:
                    pass
            
            logger.info("Clock event received - triggering inference", 
                       event_type=event_type, 
                       minute=minute.isoformat())
            
            # 获取活跃股票列表
            symbols = await self._get_active_symbols()
            
            logger.info(f"🎯 Found {len(symbols)} active symbols: {symbols[:5]}...")  # 显示前5个
            
            if not symbols:
                logger.warning("⚠️ No active symbols for inference")
                return
            
            # 批量推理
            logger.info(f"🧠 Starting batch inference for {len(symbols)} symbols...")
            signals = await self._batch_inference(symbols, minute)
            
            logger.info(f"🎯 Generated {len(signals)} signals from {len(symbols)} symbols")
            
            # 发送信号
            for i, signal in enumerate(signals):
                await self._send_signal(signal)
                logger.info(f"📡 Sent signal {i+1}/{len(signals)}: {signal['symbol']} = {signal.get('signal_strength', 0):.3f}")
            
            if signals:
                logger.info(f"✅ Successfully sent {len(signals)} signals", 
                           minute=minute.isoformat())
            else:
                logger.info(f"ℹ️ No signals generated this minute", 
                           minute=minute.isoformat())
            
        except Exception as e:
            logger.error("Failed to handle clock event", error=str(e))
    
    async def _handle_market_event(self, envelope: MessageEnvelope):
        """处理市场数据事件 - 更新缓存"""
        try:
            print("收到市场数据事件")
            market_data = envelope.payload
            bars = market_data.get('bars', [])
            
            print(f"收到 {len(bars)} 条市场数据")
            
            if not bars:
                print("没有市场数据，跳过")
                return
            
            # 处理每个股票的数据
            for bar in bars:
                symbol = bar['symbol']
                print(f"处理股票 {symbol} 的数据")
                
                # 更新特征缓存
                if symbol not in self.feature_cache:
                    self.feature_cache[symbol] = pd.DataFrame()
                    print(f"为 {symbol} 创建新的特征缓存")
                
                # 显示当前缓存大小
                cache_size = len(self.feature_cache[symbol])
                print(f"{symbol} 当前缓存大小: {cache_size}")
                
                # 添加新数据
                new_row = pd.DataFrame([bar])
                # 统一将timestamp转换为UTC有时区
                new_row['timestamp'] = pd.to_datetime(new_row['timestamp'], utc=True)
                
                # 避免重复数据
                if not self.feature_cache[symbol].empty:
                    existing_times = self.feature_cache[symbol]['timestamp']
                    if new_row['timestamp'].iloc[0] in existing_times.values:
                        continue
                
                # 使用loc直接添加行，避免concat警告
                if self.feature_cache[symbol].empty:
                    self.feature_cache[symbol] = new_row.copy()
                else:
                    next_idx = len(self.feature_cache[symbol])
                    for col in new_row.columns:
                        self.feature_cache[symbol].loc[next_idx, col] = new_row[col].iloc[0]
                
                # 按时间排序
                self.feature_cache[symbol] = self.feature_cache[symbol].sort_values('timestamp')
                
                # 清理过期数据 - 修复timezone问题
                # 统一使用UTC有时区的cutoff时间
                cutoff_time = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=self.lookback_minutes * 2)
                mask = self.feature_cache[symbol]['timestamp'] > cutoff_time
                self.feature_cache[symbol] = self.feature_cache[symbol][mask]
            
            logger.debug(f"Updated cache for {len(bars)} symbols", 
                        cache_sizes={k: len(v) for k, v in self.feature_cache.items()})
            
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
                
                # 准备特征数据
                feature_values = features.values.reshape(1, -1)
                
                # 应用标准化（如果有）
                if self.scaler is not None:
                    feature_values = self.scaler.transform(feature_values)
                
                # 多模型推理
                predictions = {}
                for model_name, model in self.models.items():
                    if model is not None:
                        try:
                            # 支持不同类型的模型
                            if hasattr(model, 'predict'):
                                pred = model.predict(feature_values)
                                if isinstance(pred, np.ndarray):
                                    pred = pred[0] if pred.ndim > 0 else pred
                                predictions[model_name] = float(pred)
                            else:
                                logger.warning(f"模型 {model_name} 没有 predict 方法")
                        except Exception as e:
                            logger.error(f"模型 {model_name} 推理失败: {e}")
                            continue
                
                # 融合预测
                if predictions:
                    final_score = self._ensemble_predictions(predictions)
                else:
                    # 无模型时使用基线规则：近5期收益与均线比率
                    try:
                        ret5 = float(features.iloc[0].get('returns_5', 0.0))
                        ma_ratio = float(features.iloc[0].get('ma_ratio', 1.0)) - 1.0
                        vol = float(features.iloc[0].get('volatility', 0.0))
                        # 放大权重以便联调期更易产生信号
                        raw = (ret5 * 6.0) + (ma_ratio * 3.0) - (vol * 0.5)
                        final_score = float(np.tanh(raw))
                        predictions['baseline'] = final_score
                    except Exception as e:
                        logger.debug("Baseline scoring failed", error=str(e))
                        final_score = 0.0
                
                # 生成信号
                logger.debug(f"🔢 {symbol}: final_score={final_score:.4f}, threshold={self.signal_threshold}")
                
                if abs(final_score) > self.signal_threshold:
                    signal = self._create_signal(
                        symbol, minute, final_score, predictions, features
                    )
                    signals.append(signal)
                    logger.info(f"🎯 Signal generated for {symbol}: {final_score:.4f}")
                else:
                    logger.debug(f"🚫 No signal for {symbol}: score {final_score:.4f} below threshold {self.signal_threshold}")
                    
            except Exception as e:
                logger.error(f"❌ Failed to process {symbol}", error=str(e))
        
        # 统计本批分数范围
        try:
            logger.debug("Batch inference completed",
                         count=len(signals),
                         threshold=self.signal_threshold)
        except Exception:
            pass
        return signals
    
    async def _calculate_features(self, symbol: str, minute: datetime) -> Optional[pd.DataFrame]:
        """计算特征"""
        if symbol not in self.feature_cache:
            return None
        
        df = self.feature_cache[symbol].copy()
        
        if len(df) < 5:  # 需要至少5个数据点（降低要求用于测试）
            logger.debug(f"📊 Insufficient data for {symbol}: {len(df)} rows (need ≥5)")
            return None
        
        logger.debug(f"📈 Calculating features for {symbol} with {len(df)} data points")
        
        try:
            # 使用统一的特征配置
            if self.feature_config and 'order' in self.feature_config:
                feature_order = self.feature_config['order']
            else:
                # 回退到默认特征顺序
                from features.expressions import FEATURE_ORDER
                feature_order = FEATURE_ORDER
            
            logger.debug(f"📊 使用特征顺序: {feature_order}")
            
            # 计算技术指标特征
            features = pd.Series(dtype=float, index=feature_order)
            
            # 价格特征
            returns = df['close'].pct_change()
            features['returns_1'] = returns.iloc[-1] if len(returns) >= 2 else 0.0
            features['returns_5'] = returns.iloc[-5:].sum() if len(returns) >= 6 else 0.0
            features['returns_20'] = returns.iloc[-20:].sum() if len(returns) >= 21 else 0.0
            
            # 移动平均
            ma_5 = df['close'].rolling(5, min_periods=5).mean().iloc[-1]
            ma_20 = df['close'].rolling(20, min_periods=20).mean().iloc[-1]
            features['ma_5'] = ma_5 if not pd.isna(ma_5) else 0.0
            features['ma_20'] = ma_20 if not pd.isna(ma_20) else 0.0
            features['ma_ratio'] = (ma_5 / ma_20 - 1) if (not pd.isna(ma_5) and not pd.isna(ma_20) and ma_20 != 0) else 0.0
            
            # 成交量特征
            volume_mean = df['volume'].rolling(20, min_periods=10).mean().iloc[-1]
            features['volume_ratio'] = (df['volume'].iloc[-1] / volume_mean) if (not pd.isna(volume_mean) and volume_mean > 0) else 1.0
            features['vwap_ratio'] = (df['vwap'].iloc[-1] / df['close'].iloc[-1]) if df['close'].iloc[-1] != 0 else 1.0
            
            # 波动率
            volatility = returns.rolling(20, min_periods=10).std().iloc[-1]
            features['volatility'] = volatility if not pd.isna(volatility) else 0.0
            
            # RSI
            if len(df) >= 15:
                delta = df['close'].diff()
                gain = delta.where(delta > 0, 0).rolling(14, min_periods=7).mean().iloc[-1]
                loss = (-delta.where(delta < 0, 0)).rolling(14, min_periods=7).mean().iloc[-1]
                
                if not pd.isna(gain) and not pd.isna(loss) and loss > 0:
                    rs = gain / loss
                    features['rsi'] = 100 - 100 / (1 + rs)
                else:
                    features['rsi'] = 50.0
            else:
                features['rsi'] = 50.0
            
            # 填充缺失值和异常值
            features = features.fillna(0)
            features = features.replace([np.inf, -np.inf], 0)
            
            # 转换为DataFrame格式（单行）
            features_df = pd.DataFrame([features])
            
            logger.debug(f"Features calculated for {symbol}", 
                        features={k: f"{v:.4f}" for k, v in features.items()})
            
            return features_df
            
        except Exception as e:
            logger.error(f"Feature calculation failed for {symbol}", error=str(e))
            return None
    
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
        
        now_utc = datetime.now(timezone.utc)
        cooldown_until = self.signal_cooldown[symbol]
        if cooldown_until.tzinfo is None:
            cooldown_until = cooldown_until.replace(tzinfo=timezone.utc)
        return now_utc < cooldown_until
    
    async def _send_signal(self, signal: Dict):
        """发送信号到 Kafka"""
        topic = f"signals.{self.config.env.env}.v1.{self.strategy_name}"
        
        await self.producer.send_message(
            topic=topic,
            payload=signal,
            key=signal['symbol'],
            source="qlib_online"
        )
        
        logger.info("Signal sent",
                   symbol=signal['symbol'],
                   type=signal['signal_type'],
                   strength=signal['signal_strength'],
                   topic=topic)


async def main():
    """主函数"""
    print("Qlib在线服务开始启动...")
    try:
        print("加载配置...")
        config = TradingConfig.load()
        config.service.name = "qlib_online"
        print("配置加载完成")
        
        print("创建QlibOnlineService实例...")
        service = QlibOnlineService(config, strategy_name="momentum")
        print("QlibOnlineService实例创建完成")
        
        print("启动服务...")
        await service.start()
        print("服务启动完成，开始运行...")
        
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("收到停止信号")
        logger.info("Shutting down Qlib online service...")
        await service.stop()
    except Exception as e:
        print(f"服务运行失败: {e}")
        import traceback
        traceback.print_exc()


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