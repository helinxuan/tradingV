#!/usr/bin/env python3
"""
Qlib Alpha158 在线推理服务
专门用于加载和使用Qlib标准Alpha158模型
"""

import asyncio
import pickle
import sys
import json
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set
from pathlib import Path
import pandas as pd
import structlog
from infrastructure.clickhouse.client import ClickHouseClient

# 添加项目根目录到路径
sys.path.append(str(Path(__file__).parent.parent.parent))

# 导入Qlib
import qlib
from qlib.constant import REG_US
from qlib.data.dataset import DatasetH
from qlib.utils import init_instance_by_config

from infrastructure.kafka.consumer import AsyncConsumer
from infrastructure.kafka.producer import AsyncProducer
from configs.base import TradingConfig, MessageEnvelope

logger = structlog.get_logger()


class QlibOnlineService:
    """
    Qlib在线推理服务 - 支持多模型融合架构
    
    功能：
    1. 动态加载多个Qlib模型版本
    2. 多模型融合推理
    3. 阈值/冷却/黑名单风控机制
    4. 实时特征计算和信号生成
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
            username=config.env.clickhouse_user,
            password=config.env.clickhouse_password
        )
        
        # 多模型架构
        self.models: Dict[str, Dict] = {}  # 模型注册表: {model_id: {model, handler, meta, weight}}
        self.model_weights: Dict[str, float] = {}  # 模型权重配置
        
        # 向后兼容：主模型引用
        self.qlib_model = None
        self.alpha158_handler = None
        self.model_meta = None
        
        # 特征窗口
        self.lookback_days = 60  # Alpha158需要的历史数据天数
        
        # 风控机制
        self.signal_cooldown: Dict[str, datetime] = {}
        self.cooldown_minutes = 1
        self.signal_threshold = 0.001
        self.blacklist_symbols: Set[str] = set()  # 黑名单股票
        
        logger.info("Qlib在线推理服务初始化", 
                   service_name=config.service.name,
                   multi_model_support=True,
                   current_models=len(self.models))
    
    async def start(self):
        """启动服务"""
        await self.producer.start()
        
        # 初始化Qlib
        await self._init_qlib()
        
        # 加载模型（多模型架构）
        await self._load_models()
        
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
            logger.info("Qlib初始化成功", provider_uri=str(provider_uri))
        except Exception as e:
            logger.error("Qlib初始化失败", error=str(e))
            raise
    
    async def register_model(self, model_id: str, model_path: Path, weight: float = 1.0):
        """
        注册模型到多模型融合系统

        Args:
            model_id: 模型标识符
            model_path: 模型目录路径
            weight: 模型权重（用于融合）
        """
        try:
            # 加载模型组件
            model_dict = {
                'model': None,
                'handler': None,
                'handler_config': None,
                'meta': None,
                'weight': weight,
                'path': model_path
            }
            
            # 加载元数据
            meta_path = model_path / "meta.json"
            if meta_path.exists():
                with open(meta_path, 'r', encoding='utf-8') as f:
                    model_dict['meta'] = json.load(f)
            
            # 加载模型
            model_file = model_path / "model.pkl"
            if model_file.exists():
                loop = asyncio.get_event_loop()
                model_dict['model'] = await loop.run_in_executor(None, self._load_pickle_file, model_file)
            
            # 加载处理器
            handler_file = model_path / "handler.pkl"
            if handler_file.exists():
                loop = asyncio.get_event_loop()
                model_dict['handler'] = await loop.run_in_executor(None, self._load_pickle_file, handler_file)
                handler_config = getattr(model_dict['handler'], 'config', None)
                if handler_config:
                    model_dict['handler_config'] = deepcopy(handler_config)

            # 注册模型
            self.models[model_id] = model_dict
            self.model_weights[model_id] = weight

            logger.info("模型注册成功", 
                       model_id=model_id,
                       weight=weight,
                       model_type=model_dict['meta'].get('model_type') if model_dict['meta'] else 'unknown')
            
        except Exception as e:
            logger.error("模型注册失败", model_id=model_id, error=str(e))
            
    def ensemble_predict(
        self,
        prediction_map: Dict[str, pd.Series],
        symbol: str,
        timestamp: pd.Timestamp,
    ) -> Optional[float]:
        """对单只股票执行多模型加权融合"""

        if not prediction_map:
            return None

        predictions: List[float] = []
        weights: List[float] = []

        for model_id, series in prediction_map.items():
            if series is None:
                continue

            score = self._extract_prediction_score(series, symbol, timestamp)
            if score is None:
                continue

            predictions.append(score)
            weights.append(self.model_weights.get(model_id, 1.0))

        if not predictions:
            return None

        total_weight = sum(weights)
        if total_weight <= 0:
            total_weight = float(len(predictions))

        weighted_sum = sum(p * w for p, w in zip(predictions, weights))
        return weighted_sum / total_weight

    def is_symbol_blacklisted(self, symbol: str) -> bool:
        """检查股票是否在黑名单中"""
        return symbol in self.blacklist_symbols

    def _extract_prediction_score(
        self,
        prediction: pd.Series,
        symbol: str,
        timestamp: pd.Timestamp,
    ) -> Optional[float]:
        """从模型预测结果中提取指定股票在目标时间的得分"""

        if prediction is None or prediction.empty:
            return None

        ts = pd.Timestamp(timestamp)
        if ts.tzinfo is not None:
            ts = ts.tz_convert(None)

        try:
            if isinstance(prediction.index, pd.MultiIndex):
                index_names = prediction.index.names or []

                # 优先根据索引名称匹配
                if "datetime" in index_names and "instrument" in index_names:
                    datetime_level = index_names.index("datetime")
                    instrument_level = index_names.index("instrument")

                    if datetime_level == 0 and instrument_level == 1:
                        key = (ts, symbol)
                    elif datetime_level == 1 and instrument_level == 0:
                        key = (symbol, ts)
                    else:
                        key = None

                    if key is not None and key in prediction.index:
                        return float(prediction.loc[key])

                # 通用回退：尝试(xs)方法
                try:
                    instrument_slice = prediction.xs(symbol, level="instrument")
                    if ts in instrument_slice.index:
                        return float(instrument_slice.loc[ts])
                except (KeyError, ValueError):
                    pass

                try:
                    instrument_slice = prediction.xs(symbol)
                    if ts in instrument_slice.index:
                        return float(instrument_slice.loc[ts])
                except (KeyError, ValueError):
                    pass

                # 再次尝试常见顺序
                for key in ((ts, symbol), (symbol, ts)):
                    if key in prediction.index:
                        return float(prediction.loc[key])

            else:
                if ts in prediction.index:
                    return float(prediction.loc[ts])

                if len(prediction) == 1:
                    return float(prediction.iloc[0])

        except Exception as extract_error:
            logger.warning(
                "提取预测得分失败",
                symbol=symbol,
                timestamp=str(timestamp),
                error=str(extract_error),
            )

        return None
    
    def add_to_blacklist(self, symbol: str, reason: str = ""):
        """添加股票到黑名单"""
        self.blacklist_symbols.add(symbol)
        logger.warning("股票加入黑名单", symbol=symbol, reason=reason)
    
    def remove_from_blacklist(self, symbol: str):
        """从黑名单移除股票"""
        self.blacklist_symbols.discard(symbol)
        logger.info("股票移出黑名单", symbol=symbol)

    async def _load_models(self):
        """加载并注册Qlib Alpha158模型（支持多版本融合）"""
        try:
            model_base_dir = Path("models/qlib_alpha158")
            if not model_base_dir.exists():
                logger.error(" 模型目录不存在", path=str(model_base_dir))
                return

            version_dirs = sorted([d for d in model_base_dir.glob("v*") if d.is_dir()])
            if not version_dirs:
                logger.error(" 未找到任何模型版本")
                return

            logger.info("发现模型版本", count=len(version_dirs))

            for version_path in version_dirs:
                model_id = version_path.name
                meta_weight = 1.0

                meta_path = version_path / "meta.json"
                if meta_path.exists():
                    try:
                        with open(meta_path, 'r', encoding='utf-8') as meta_file:
                            meta = json.load(meta_file)
                            meta_weight = float(meta.get('ensemble_weight', meta.get('weight', 1.0)))
                    except Exception as meta_error:
                        logger.warning(" 读取模型元数据失败", model_id=model_id, error=str(meta_error))

                await self.register_model(model_id=model_id, model_path=version_path, weight=meta_weight)

            if not self.models:
                logger.error(" 未成功注册任何模型")
                return

            latest_model_id = version_dirs[-1].name
            latest_model = self.models.get(latest_model_id)
            if latest_model:
                self.qlib_model = latest_model.get('model')
                self.alpha158_handler = latest_model.get('handler')
                meta = latest_model.get('meta') or {}
                meta_copy = deepcopy(meta)
                meta_copy['model_versions'] = list(self.models.keys())
                self.model_meta = meta_copy

            logger.info(
                "模型注册完成",
                registered_models=list(self.models.keys()),
                primary_model=latest_model_id,
            )

        except Exception as e:
            logger.error(" 模型加载失败", error=str(e))
            raise
    
    def _load_pickle_file(self, file_path: Path):
        """在同步环境中加载pickle文件"""
        with open(file_path, "rb") as f:
            return pickle.load(f)

    async def _generate_model_predictions(
        self,
        symbols: List[str],
        start_time: pd.Timestamp,
        end_time: pd.Timestamp,
    ) -> Dict[str, pd.Series]:
        """针对所有已注册模型生成预测结果"""

        prediction_map: Dict[str, pd.Series] = {}

        for model_id, model_dict in self.models.items():
            model = model_dict.get('model')
            if model is None:
                continue

            dataset = self._create_dataset_for_model(
                model_id=model_id,
                model_dict=model_dict,
                symbols=symbols,
                start_time=start_time,
                end_time=end_time,
            )

            if dataset is None:
                logger.warning(" 构建推理数据集失败", model_id=model_id)
                continue

            try:
                prediction = model.predict(dataset, segment="infer")
                prediction_map[model_id] = prediction
            except Exception as predict_error:
                logger.warning(
                    "模型预测失败",
                    model_id=model_id,
                    error=str(predict_error),
                )

        return prediction_map

    def _create_dataset_for_model(
        self,
        model_id: str,
        model_dict: Dict[str, Any],
        symbols: List[str],
        start_time: pd.Timestamp,
        end_time: pd.Timestamp,
    ) -> Optional[DatasetH]:
        """为特定模型构造推理用Dataset"""

        handler = self._instantiate_handler_for_inference(
            model_id=model_id,
            model_dict=model_dict,
            symbols=symbols,
            start_time=start_time,
            end_time=end_time,
        )

        if handler is None:
            return None

        start_str = start_time.strftime("%Y-%m-%d")
        end_str = end_time.strftime("%Y-%m-%d")

        dataset = DatasetH(handler=handler, segments={"infer": (start_str, end_str)})

        try:
            # 预加载特征，确保预测阶段无需再准备数据
            dataset.prepare("infer", col_set="feature")
        except Exception as prepare_error:
            logger.warning(
                "数据集预处理失败",
                model_id=model_id,
                error=str(prepare_error),
            )

        return dataset

    def _instantiate_handler_for_inference(
        self,
        model_id: str,
        model_dict: Dict[str, Any],
        symbols: List[str],
        start_time: pd.Timestamp,
        end_time: pd.Timestamp,
    ) -> Optional[Any]:
        """根据模型配置创建用于推理的Handler实例"""

        handler_config = model_dict.get('handler_config')

        if handler_config:
            config = deepcopy(handler_config)
            kwargs = config.setdefault("kwargs", {})

            if symbols:
                instruments = kwargs.get("instruments")
                if isinstance(instruments, (list, tuple, set)):
                    instrument_set = set(instruments)
                    instrument_set.update(symbols)
                    kwargs["instruments"] = sorted(instrument_set)
                else:
                    # 如果原配置为字符串（例如市场指数），保持不变
                    kwargs.setdefault("instruments", instruments or symbols)

            def _update_time_field(field: str, value: pd.Timestamp, comparison: str):
                if value is None:
                    return

                existing = kwargs.get(field)
                try:
                    existing_ts = pd.Timestamp(existing) if existing else None
                except Exception:
                    existing_ts = None

                if comparison == "min":
                    if existing_ts is None or existing_ts > value:
                        kwargs[field] = value.strftime("%Y-%m-%d")
                elif comparison == "max":
                    if existing_ts is None or existing_ts < value:
                        kwargs[field] = value.strftime("%Y-%m-%d")

            _update_time_field("start_time", start_time, "min")
            _update_time_field("end_time", end_time, "max")

            try:
                return init_instance_by_config(config)
            except Exception as init_error:
                logger.warning(
                    "根据配置实例化Handler失败",
                    model_id=model_id,
                    error=str(init_error),
                )

        handler = model_dict.get('handler')
        if handler is None:
            return None

        try:
            return deepcopy(handler)
        except Exception as copy_error:
            logger.warning(
                "处理器深拷贝失败，使用原始实例",
                model_id=model_id,
                error=str(copy_error),
            )
            return handler

    @staticmethod
    def _normalize_timestamp(value: str) -> Optional[pd.Timestamp]:
        """将时钟事件中的时间字段转换为UTC时间戳"""

        if not value:
            return None

        try:
            ts = pd.Timestamp(value)
        except Exception:
            return None

        if ts.tzinfo is None:
            ts = ts.tz_localize(timezone.utc)
        else:
            ts = ts.tz_convert(timezone.utc)

        return ts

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
            
            logger.info("收到时钟事件", 
                       event_type=event_type,
                       timestamp=clock_data.get('timestamp'))
            
            if event_type == "minute_close":
                # 执行推理
                await self._run_inference(clock_data)
                
        except Exception as e:
            logger.error(" 处理时钟事件失败", error=str(e))
    
    async def _run_inference(self, clock_data: Dict):
        """执行推理"""
        try:
            if not self.models:
                logger.warning("未注册任何模型，跳过推理")
                return

            # 从时钟事件获取时间戳（优先使用minute字段）
            raw_timestamp = clock_data.get('minute') or clock_data.get('timestamp')
            event_ts = self._normalize_timestamp(raw_timestamp)
            if event_ts is None:
                logger.warning(" 时钟事件缺少时间戳", clock_data=clock_data)
                return

            # 获取股票列表 (使用NASDAQ100的前10只股票作为示例)
            symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA', 'NVDA', 'NFLX', 'AMD', 'CRM', 'ADBE']

            if not symbols:
                logger.warning(" 股票列表为空，跳过推理")
                return

            logger.info(
                "开始推理",
                symbols_count=len(symbols),
                timestamp=event_ts.isoformat(),
            )

            history_start = event_ts - pd.Timedelta(days=self.lookback_days)
            prediction_map = await self._generate_model_predictions(
                symbols=symbols,
                start_time=history_start,
                end_time=event_ts,
            )

            if not prediction_map:
                logger.warning(
                    " 未生成任何模型预测",
                    timestamp=event_ts.isoformat(),
                    registered_models=list(self.models.keys()),
                )
                return

            timestamp_output = raw_timestamp or event_ts.isoformat()

            # 为每个股票生成信号
            signals = []
            for symbol in symbols:
                try:
                    # 风控检查1: 黑名单过滤
                    if self.is_symbol_blacklisted(symbol):
                        logger.debug("股票在黑名单中，跳过", symbol=symbol)
                        continue
                    
                    # 风控检查2: 冷却期检查
                    now = datetime.now(timezone.utc)
                    if symbol in self.signal_cooldown:
                        cooldown_end = self.signal_cooldown[symbol]
                        if now < cooldown_end:
                            logger.debug("股票在冷却期，跳过",
                                       symbol=symbol,
                                       cooldown_remaining=(cooldown_end - now).total_seconds())
                            continue

                    score = self.ensemble_predict(prediction_map, symbol, event_ts)
                    if score is None:
                        logger.debug("缺少有效预测，跳过", symbol=symbol)
                        continue

                    # 风控检查3: 阈值过滤
                    if abs(score) <= self.signal_threshold:
                        continue

                    # 生成信号
                    signal_type = "BUY" if score > 0 else "SELL"
                    strength = min(abs(score) * 10, 1.0)  # 归一化强度

                    signal = {
                        "symbol": symbol,
                        "signal_type": signal_type,
                        "strength": strength,
                        "score": float(score),
                        "timestamp": timestamp_output,
                        "model_version": self.model_meta.get('training_time', 'unknown') if self.model_meta else 'multi_model',
                        "feature_count": 158,
                        "models_used": len(prediction_map),
                        "model_versions": list(prediction_map.keys()),
                    }

                    # 设置冷却期
                    self.signal_cooldown[symbol] = now + timedelta(minutes=self.cooldown_minutes)

                    signals.append(signal)

                    logger.info("生成信号",
                              symbol=symbol,
                              signal_type=signal_type,
                              strength=strength,
                              score=score,
                              models_count=len(prediction_map))

                except Exception as e:
                    logger.error(" 股票推理失败", symbol=symbol, error=str(e))

            # 发送信号
            if signals:
                await self._send_signals(signals)
                logger.info(" 信号发送完成", count=len(signals))
            else:
                logger.info(" 本轮未生成信号")
                
        except Exception as e:
            logger.error(" 推理执行失败", error=str(e))
    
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
                
            logger.info("信号发送成功", count=len(signals), topic=topic)
            
        except Exception as e:
            logger.error(" 信号发送失败", error=str(e))


async def main():
    """主函数"""
    # 加载配置文件
    config = TradingConfig.load()
    config.service.name = "qlib_alpha158_service"
    service = QlibOnlineService(config)
    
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
