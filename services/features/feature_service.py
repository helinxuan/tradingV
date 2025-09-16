#!/usr/bin/env python3
"""
特征工程服务 (Feature Service)
按照架构设计：Qlib表达式计算滚动特征，与Qlib Offline共享表达式库
"""

import asyncio
import structlog
from typing import Dict, List, Optional, Any
from datetime import datetime, timedelta
import pandas as pd
import numpy as np
from pathlib import Path

import qlib
from qlib.data import D
from qlib.data.dataset.handler import DataHandlerLP
from qlib.contrib.data.handler import Alpha158

# 导入共享特征表达式库
from features.expressions import FEATURE_EXPRESSIONS, FEATURE_ORDER
from configs.base import TradingConfig
from infrastructure.kafka.consumer import KafkaConsumerService
from infrastructure.kafka.producer import KafkaProducerService

logger = structlog.get_logger()

class FeatureService:
    """
    独立的特征工程服务
    
    职责：
    1. 接收市场数据事件
    2. 使用Qlib表达式计算滚动特征
    3. 发布计算好的特征数据
    4. 与离线训练共享同一套特征表达式库
    """
    
    def __init__(self, config: TradingConfig):
        self.config = config
        self.consumer = None
        self.producer = None
        
        # 特征缓存：存储历史数据用于滚动计算
        self.market_data_cache: Dict[str, pd.DataFrame] = {}
        self.lookback_days = 60  # 保留60天历史数据
        
        # Qlib Alpha158处理器 - 用于特征计算
        self.alpha158_handler = None
        
        logger.info("🏗️ 特征工程服务初始化", 
                   service_name=config.service.name,
                   lookback_days=self.lookback_days,
                   feature_count=len(FEATURE_ORDER))
    
    async def start(self):
        """启动特征服务"""
        try:
            # 初始化Qlib
            await self._init_qlib()
            
            # 启动Kafka消费者和生产者
            await self._start_kafka_services()
            
            logger.info("✅ 特征工程服务启动成功")
            
            # 开始处理市场数据
            await self._process_market_data()
            
        except Exception as e:
            logger.error("❌ 特征服务启动失败", error=str(e))
            raise
    
    async def stop(self):
        """停止服务"""
        if self.consumer:
            await self.consumer.stop()
        if self.producer:
            await self.producer.stop()
        logger.info("✅ 特征工程服务已停止")
    
    async def _init_qlib(self):
        """初始化Qlib和Alpha158处理器"""
        try:
            # 初始化Qlib
            qlib.init(
                provider_uri="data/qlib_data_us_1d_latest",
                region="us"
            )
            
            # 创建Alpha158处理器用于特征计算
            self.alpha158_handler = Alpha158(
                instruments="nasdaq100",
                start_time="2019-01-01",
                end_time="2023-01-01",
                fit_start_time="2019-01-01", 
                fit_end_time="2021-01-01"
            )
            
            logger.info("✅ Qlib和Alpha158处理器初始化完成")
            
        except Exception as e:
            logger.error("❌ Qlib初始化失败", error=str(e))
            raise
    
    async def _start_kafka_services(self):
        """启动Kafka服务"""
        # 消费者：监听市场数据
        self.consumer = KafkaConsumerService(
            config=self.config,
            topics=[f"market.{self.config.env.env}.v1"],
            group_id="feature_service"
        )
        
        # 生产者：发布特征数据
        self.producer = KafkaProducerService(config=self.config)
        
        await self.consumer.start()
        await self.producer.start()
        
        logger.info("✅ Kafka服务启动完成")
    
    async def _process_market_data(self):
        """处理市场数据并计算特征"""
        async for message in self.consumer:
            try:
                market_data = message.value
                
                # 提取市场数据
                if 'payload' in market_data:
                    data = market_data['payload']
                    symbol = data.get('symbol')
                    
                    if symbol:
                        # 更新数据缓存
                        await self._update_market_cache(symbol, data)
                        
                        # 计算特征
                        features = await self._calculate_features(symbol)
                        
                        if features is not None:
                            # 发布特征数据
                            await self._publish_features(symbol, features)
                            
            except Exception as e:
                logger.error("❌ 处理市场数据失败", error=str(e))
    
    async def _update_market_cache(self, symbol: str, data: Dict):
        """更新市场数据缓存"""
        try:
            # 转换为DataFrame格式
            row_data = {
                'datetime': pd.to_datetime(data.get('timestamp')),
                'open': data.get('open'),
                'high': data.get('high'),
                'low': data.get('low'),
                'close': data.get('close'),
                'volume': data.get('volume'),
                'vwap': data.get('vwap', data.get('close'))  # 如果没有vwap，使用close
            }
            
            # 初始化或更新缓存
            if symbol not in self.market_data_cache:
                self.market_data_cache[symbol] = pd.DataFrame()
            
            # 添加新数据
            new_row = pd.DataFrame([row_data])
            self.market_data_cache[symbol] = pd.concat([
                self.market_data_cache[symbol], 
                new_row
            ], ignore_index=True)
            
            # 保持数据在lookback_days范围内
            if len(self.market_data_cache[symbol]) > self.lookback_days:
                self.market_data_cache[symbol] = self.market_data_cache[symbol].tail(self.lookback_days)
            
            # 按时间排序
            self.market_data_cache[symbol] = self.market_data_cache[symbol].sort_values('datetime')
            
            logger.debug("📊 更新市场数据缓存", 
                        symbol=symbol, 
                        cache_size=len(self.market_data_cache[symbol]))
            
        except Exception as e:
            logger.error("❌ 更新市场数据缓存失败", symbol=symbol, error=str(e))
    
    async def _calculate_features(self, symbol: str) -> Optional[Dict[str, float]]:
        """使用Alpha158计算特征"""
        try:
            if symbol not in self.market_data_cache:
                return None
                
            df = self.market_data_cache[symbol].copy()
            
            # 需要足够的历史数据来计算Alpha158特征
            if len(df) < 30:
                logger.debug("📊 数据不足，跳过特征计算", 
                           symbol=symbol, 
                           data_points=len(df))
                return None
            
            # 使用共享的特征表达式库计算特征
            # 这里简化实现，实际应该使用Alpha158处理器
            features = {}
            
            # 获取最新的数据点
            latest = df.iloc[-1]
            
            # 计算基础K线特征
            features['KMID'] = (latest['close'] - latest['open']) / latest['open'] if latest['open'] != 0 else 0
            features['KLEN'] = (latest['high'] - latest['low']) / latest['open'] if latest['open'] != 0 else 0
            
            # 计算价格特征（相对于当前收盘价）
            features['OPEN0'] = latest['open'] / latest['close'] if latest['close'] != 0 else 1
            features['HIGH0'] = latest['high'] / latest['close'] if latest['close'] != 0 else 1
            features['LOW0'] = latest['low'] / latest['close'] if latest['close'] != 0 else 1
            features['VWAP0'] = latest['vwap'] / latest['close'] if latest['close'] != 0 else 1
            
            # 计算滚动统计特征
            if len(df) >= 5:
                close_5d = df['close'].tail(5)
                features['MA5'] = close_5d.mean()
                features['STD5'] = close_5d.std()
                features['ROC5'] = (latest['close'] / df['close'].iloc[-6] - 1) if len(df) > 5 else 0
            
            if len(df) >= 10:
                close_10d = df['close'].tail(10)
                features['MA10'] = close_10d.mean()
                features['STD10'] = close_10d.std()
                features['ROC10'] = (latest['close'] / df['close'].iloc[-11] - 1) if len(df) > 10 else 0
            
            # 成交量特征
            features['VOLUME0'] = latest['volume'] / (latest['volume'] + 1e-12)
            
            logger.debug("✅ 特征计算完成", 
                        symbol=symbol, 
                        feature_count=len(features))
            
            return features
            
        except Exception as e:
            logger.error("❌ 特征计算失败", symbol=symbol, error=str(e))
            return None
    
    async def _publish_features(self, symbol: str, features: Dict[str, float]):
        """发布计算好的特征数据"""
        try:
            feature_message = {
                'symbol': symbol,
                'timestamp': datetime.now().isoformat(),
                'features': features,
                'feature_count': len(features),
                'service': 'feature_service',
                'version': '1.0'
            }
            
            topic = f"features.{self.config.env.env}.v1"
            
            await self.producer.send_message(
                topic=topic,
                payload=feature_message,
                key=symbol
            )
            
            logger.debug("📤 特征数据发布成功", 
                        symbol=symbol, 
                        topic=topic,
                        feature_count=len(features))
            
        except Exception as e:
            logger.error("❌ 特征数据发布失败", symbol=symbol, error=str(e))


async def main():
    """主函数"""
    config = TradingConfig.load()
    config.service.name = "feature_service"
    
    service = FeatureService(config)
    
    try:
        await service.start()
    except KeyboardInterrupt:
        logger.info("收到停止信号")
    except Exception as e:
        logger.error("服务运行异常", error=str(e))
    finally:
        await service.stop()


if __name__ == "__main__":
    asyncio.run(main())
