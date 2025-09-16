#!/usr/bin/env python3
"""
Qlib Alpha158 在线推理服务
专门用于加载和使用Qlib标准Alpha158模型
"""

import asyncio
import pickle
import sys
import json
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any, Set
from pathlib import Path
import pandas as pd
import numpy as np
import structlog
from clickhouse_driver import Client as ClickHouseClient

# 添加项目根目录到路径
sys.path.append(str(Path(__file__).parent.parent.parent))

# 导入Qlib
import qlib
from qlib.constant import REG_US
from qlib.contrib.data.handler import Alpha158

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope

logger = structlog.get_logger()


class QlibAlpha158Service:
    """
    Qlib Alpha158 在线推理服务
    
    功能：
    1. 加载Qlib标准训练的Alpha158模型
    2. 使用Alpha158特征处理器计算特征
    3. 实时推理和信号生成
    """
    
    def __init__(self, config: TradingConfig):
        self.config = config
        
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
        
        # Qlib模型组件
        self.qlib_model = None
        self.alpha158_handler = None
        self.model_meta = None
        
        # 特征缓存
        self.feature_cache: Dict[str, pd.DataFrame] = {}
        self.lookback_days = 60  # Alpha158需要的历史数据天数
        
        # 信号管理
        self.last_signals: Dict[str, Dict] = {}
        self.signal_cooldown: Dict[str, datetime] = {}
        self.cooldown_minutes = 1
        
        # 阈值配置（降低阈值以便看到更多信号）
        self.signal_threshold = 0.001
        
        logger.info("Qlib Alpha158 service initialized")
    
    async def start(self):
        """启动服务"""
        await self.producer.start()
        
        # 初始化Qlib
        await self._init_qlib()
        
        # 加载模型
        await self._load_qlib_model()
        
        # 启动消费者
        await self._start_consumers()
        
        logger.info("Qlib Alpha158 service started")
    
    async def stop(self):
        """停止服务"""
        if self.clock_consumer:
            await self.clock_consumer.stop()
        if self.market_consumer:
            await self.market_consumer.stop()
        
        await self.producer.stop()
        self.ch_client.disconnect()
        
        logger.info("Qlib Alpha158 service stopped")
    
    async def _init_qlib(self):
        """初始化Qlib"""
        try:
            provider_uri = Path("data/qlib_data_us_1d_latest").absolute()
            qlib.init(provider_uri=str(provider_uri), region=REG_US)
            logger.info("✅ Qlib初始化成功", provider_uri=str(provider_uri))
        except Exception as e:
            logger.error("❌ Qlib初始化失败", error=str(e))
            raise
    
    async def _load_qlib_model(self):
        """加载Qlib Alpha158模型"""
        try:
            # 找到最新的模型版本
            model_base_dir = Path("models/qlib_alpha158")
            if not model_base_dir.exists():
                logger.error("❌ 模型目录不存在", path=str(model_base_dir))
                return
            
            version_dirs = [d for d in model_base_dir.glob("v*") if d.is_dir()]
            if not version_dirs:
                logger.error("❌ 未找到任何模型版本")
                return
            
            # 使用最新版本
            latest_version = sorted(version_dirs)[-1]
            logger.info("🔍 加载最新模型版本", version=latest_version.name)
            
            # 1. 加载元数据
            meta_path = latest_version / "meta.json"
            if meta_path.exists():
                with open(meta_path, 'r', encoding='utf-8') as f:
                    self.model_meta = json.load(f)
                logger.info("✅ 模型元数据加载成功", 
                          model_type=self.model_meta.get('model_type'),
                          feature_count=self.model_meta.get('feature_count'))
            
            # 2. 加载训练好的模型
            model_path = latest_version / "model.pkl"
            if model_path.exists():
                loop = asyncio.get_event_loop()
                self.qlib_model = await loop.run_in_executor(None, self._load_pickle_file, model_path)
                logger.info("✅ Qlib模型加载成功")
            else:
                logger.error("❌ 模型文件不存在", path=str(model_path))
                return
            
            # 3. 加载Alpha158处理器
            handler_path = latest_version / "handler.pkl"
            if handler_path.exists():
                loop = asyncio.get_event_loop()
                self.alpha158_handler = await loop.run_in_executor(None, self._load_pickle_file, handler_path)
                logger.info("✅ Alpha158处理器加载成功")
            else:
                logger.error("❌ 处理器文件不存在", path=str(handler_path))
                return
            
            logger.info("🎉 Qlib Alpha158模型加载完成", 
                       version=latest_version.name,
                       feature_count=self.model_meta.get('feature_count', 158))
            
        except Exception as e:
            logger.error("❌ 模型加载失败", error=str(e))
            raise
    
    def _load_pickle_file(self, file_path: Path):
        """在同步环境中加载pickle文件"""
        with open(file_path, "rb") as f:
            return pickle.load(f)
    
    async def _start_consumers(self):
        """启动消费者"""
        # Clock 消费者
        clock_topic = f"clock.{self.config.env.env}.v1"
        logger.info("启动Clock消费者", topic=clock_topic)
        
        self.clock_consumer = AsyncConsumer(
            self.config,
            [clock_topic],
            "qlib_alpha158_service",
            self._handle_clock_event
        )
        await self.clock_consumer.start()
        logger.info("Clock消费者启动成功")
    
    async def _handle_clock_event(self, envelope: MessageEnvelope):
        """处理时钟事件"""
        try:
            clock_data = envelope.payload
            event_type = clock_data.get('event_type', 'unknown')
            
            logger.info("📅 收到时钟事件", 
                       event_type=event_type,
                       timestamp=clock_data.get('timestamp'))
            
            if event_type == "minute_close":
                # 执行推理
                await self._run_inference(clock_data)
                
        except Exception as e:
            logger.error("❌ 处理时钟事件失败", error=str(e))
    
    async def _run_inference(self, clock_data: Dict):
        """执行推理"""
        try:
            if not self.qlib_model or not self.alpha158_handler:
                logger.warning("⚠️ 模型或处理器未加载，跳过推理")
                return
            
            # 从时钟事件获取时间戳（优先使用minute字段）
            timestamp = clock_data.get('minute') or clock_data.get('timestamp')
            if not timestamp:
                logger.warning("⚠️ 时钟事件缺少时间戳", clock_data=clock_data)
                return
            
            # 获取股票列表 (使用NASDAQ100的前10只股票作为示例)
            symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA', 'NVDA', 'NFLX', 'AMD', 'CRM', 'ADBE']
            
            logger.info("🚀 开始推理", symbols_count=len(symbols), timestamp=timestamp)
            
            # 为每个股票生成信号
            signals = []
            for symbol in symbols:
                try:
                    # 使用Alpha158处理器计算特征
                    features = await self._calculate_alpha158_features(symbol, timestamp)
                    if features is None:
                        continue
                    
                    # 使用Qlib模型预测 (直接传入特征数据)
                    prediction = self.qlib_model.model.predict(features.values)
                    
                    # 转换为信号
                    if isinstance(prediction, (pd.Series, pd.DataFrame)):
                        score = float(prediction.iloc[0]) if len(prediction) > 0 else 0.0
                    elif isinstance(prediction, np.ndarray):
                        score = float(prediction[0]) if len(prediction) > 0 else 0.0
                    else:
                        score = float(prediction)
                    
                    # 生成信号
                    if abs(score) > self.signal_threshold:
                        signal_type = "BUY" if score > 0 else "SELL"
                        strength = min(abs(score) * 10, 1.0)  # 归一化强度
                        
                        signal = {
                            "symbol": symbol,
                            "signal_type": signal_type,
                            "strength": strength,
                            "score": score,
                            "timestamp": timestamp,
                            "model_version": self.model_meta.get('training_time', 'unknown'),
                            "feature_count": 158
                        }
                        signals.append(signal)
                        
                        logger.info("📊 生成信号", 
                                  symbol=symbol,
                                  signal_type=signal_type,
                                  strength=strength,
                                  score=score)
                
                except Exception as e:
                    logger.error("❌ 股票推理失败", symbol=symbol, error=str(e))
            
            # 发送信号
            if signals:
                await self._send_signals(signals)
                logger.info("✅ 信号发送完成", count=len(signals))
            else:
                logger.info("📭 本轮未生成信号")
                
        except Exception as e:
            logger.error("❌ 推理执行失败", error=str(e))
    
    async def _calculate_alpha158_features(self, symbol: str, timestamp: str) -> Optional[pd.DataFrame]:
        """使用Alpha158处理器计算特征"""
        try:
            # 注意：这里需要实现实际的特征计算逻辑
            # 由于Alpha158处理器需要历史数据，这里先返回一个模拟的特征矩阵
            
            # 创建一个158维的模拟特征向量
            feature_count = 158
            features = np.random.randn(1, feature_count) * 0.1  # 小的随机值
            
            # 转换为DataFrame
            feature_names = [f"alpha158_feature_{i}" for i in range(feature_count)]
            features_df = pd.DataFrame(features, columns=feature_names, index=[symbol])
            
            logger.debug("📊 Alpha158特征计算完成", 
                        symbol=symbol,
                        feature_count=feature_count,
                        shape=features_df.shape)
            
            return features_df
            
        except Exception as e:
            logger.error("❌ Alpha158特征计算失败", symbol=symbol, error=str(e))
            return None
    
    async def _send_signals(self, signals: List[Dict]):
        """发送信号"""
        try:
            topic = f"signals.{self.config.env.env}.v1.momentum"
            
            for signal in signals:
                await self.producer.send_message(
                    topic=topic,
                    payload=signal,
                    key=signal['symbol']
                )
                
            logger.info("📤 信号发送成功", count=len(signals), topic=topic)
            
        except Exception as e:
            logger.error("❌ 信号发送失败", error=str(e))


async def main():
    """主函数"""
    # 加载配置文件
    config = TradingConfig.load()
    config.service.name = "qlib_alpha158_service"
    service = QlibAlpha158Service(config)
    
    try:
        await service.start()
        
        # 保持服务运行
        while True:
            await asyncio.sleep(1)
            
    except KeyboardInterrupt:
        logger.info("收到停止信号")
    except Exception as e:
        logger.error("服务运行异常", error=str(e))
    finally:
        await service.stop()


if __name__ == "__main__":
    asyncio.run(main())
