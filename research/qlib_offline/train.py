"""Qlib 离线训练模块"""
import os
import json
import pickle
from pathlib import Path
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import pandas as pd
import numpy as np
from clickhouse_driver import Client as ClickHouseClient
import qlib
from qlib.workflow import R
from qlib.workflow.record_temp import SignalRecord, PortAnaRecord
from qlib.utils import init_instance_by_config
from qlib.data import D
from qlib.data.dataset import DatasetH
from qlib.data.dataset.handler import DataHandlerLP
import structlog

logger = structlog.get_logger()


class QlibOfflineTrainer:
    """
    Qlib 离线训练器
    
    功能：
    1. 从 ClickHouse 加载历史数据
    2. 特征工程和数据预处理
    3. 模型训练和验证
    4. 回测和性能评估
    5. 模型注册和版本管理
    """
    
    def __init__(self, config_path: str = "configs/qlib_config.yaml"):
        # 加载配置
        with open(config_path, 'r') as f:
            self.config = yaml.load(f, Loader=yaml.FullLoader)
        
        # ClickHouse 连接
        self.ch_client = ClickHouseClient(
            host=self.config['clickhouse']['host'],
            port=self.config['clickhouse']['port'],
            database=self.config['clickhouse']['database']
        )
        
        # 初始化 Qlib
        qlib.init(provider_uri=self.config['qlib']['provider_uri'])
        
        # 模型保存路径
        self.model_dir = Path("models") / self.config['strategy_name']
        self.model_dir.mkdir(parents=True, exist_ok=True)
        
        logger.info("Qlib offline trainer initialized")
    
    def load_data_from_clickhouse(
        self,
        symbols: List[str],
        start_date: str,
        end_date: str
    ) -> pd.DataFrame:
        """从 ClickHouse 加载数据"""
        symbols_str = "','".join(symbols)
        
        query = f"""
        SELECT 
            symbol,
            timestamp,
            open,
            high,
            low,
            close,
            volume,
            vwap
        FROM market.bars_1m_core
        WHERE symbol IN ('{symbols_str}')
            AND timestamp >= '{start_date}'
            AND timestamp <= '{end_date}'
        ORDER BY symbol, timestamp
        """
        
        try:
            data = self.ch_client.execute(query)
            df = pd.DataFrame(data, columns=[
                'symbol', 'timestamp', 'open', 'high', 
                'low', 'close', 'volume', 'vwap'
            ])
            
            # 转换为 Qlib 格式
            df['datetime'] = pd.to_datetime(df['timestamp'])
            df = df.set_index(['datetime', 'symbol'])
            
            logger.info(f"Loaded {len(df)} rows from ClickHouse")
            return df
            
        except Exception as e:
            logger.error("Failed to load data from ClickHouse", error=str(e))
            raise
    
    def prepare_dataset(self, df: pd.DataFrame) -> DatasetH:
        """准备 Qlib 数据集"""
        # 特征表达式
        feature_config = {
            "kbar": {
                "close": "Ref($close, 0)",
                "open": "Ref($open, 0)",
                "high": "Ref($high, 0)",
                "low": "Ref($low, 0)",
                "volume": "Ref($volume, 0)",
                "vwap": "Ref($vwap, 0)"
            },
            "price": {
                "returns_1": "Ref($close, 0) / Ref($close, 1) - 1",
                "returns_5": "Ref($close, 0) / Ref($close, 5) - 1",
                "returns_20": "Ref($close, 0) / Ref($close, 20) - 1",
                "returns_60": "Ref($close, 0) / Ref($close, 60) - 1"
            },
            "rolling": {
                "ma_5": "Mean($close, 5)",
                "ma_20": "Mean($close, 20)",
                "ma_60": "Mean($close, 60)",
                "std_20": "Std($close, 20)",
                "max_20": "Max($high, 20)",
                "min_20": "Min($low, 20)"
            },
            "volume": {
                "volume_ma_5": "Mean($volume, 5)",
                "volume_ma_20": "Mean($volume, 20)",
                "volume_ratio": "$volume / Mean($volume, 20)",
                "vwap_ratio": "$vwap / $close"
            },
            "technical": {
                "rsi": "RSI($close, 14)",
                "macd": "MACD($close)[0]",
                "macd_signal": "MACD($close)[1]",
                "bb_upper": "BBANDS($close, 20)[0]",
                "bb_lower": "BBANDS($close, 20)[2]"
            }
        }
        
        # 合并所有特征
        all_features = []
        for category, features in feature_config.items():
            for name, expr in features.items():
                all_features.append(f"{name}:{expr}")
        
        # 标签定义
        label_config = {
            "label": "Ref($close, -60) / Ref($close, 0) - 1"  # 60分钟后收益率
        }
        
        # 数据处理器配置
        handler_config = {
            "start_time": df.index.get_level_values('datetime').min(),
            "end_time": df.index.get_level_values('datetime').max(),
            "fit_start_time": df.index.get_level_values('datetime').min(),
            "fit_end_time": df.index.get_level_values('datetime').max(),
            "instruments": list(df.index.get_level_values('symbol').unique()),
            "infer_processors": [
                {"class": "RobustZScoreNorm", "kwargs": {"clip_outlier": True}},
                {"class": "Fillna", "kwargs": {"fill_value": 0}}
            ],
            "learn_processors": [
                {"class": "DropnaLabel"},
                {"class": "CSRankNorm"}
            ],
            "label": list(label_config.values())
        }
        
        # 创建数据处理器
        handler = DataHandlerLP(**handler_config)
        
        # 创建数据集
        dataset = DatasetH(
            handler=handler,
            segments={
                "train": (handler_config["start_time"], 
                         handler_config["end_time"] - timedelta(days=30)),
                "valid": (handler_config["end_time"] - timedelta(days=30),
                         handler_config["end_time"] - timedelta(days=7)),
                "test": (handler_config["end_time"] - timedelta(days=7),
                        handler_config["end_time"])
            }
        )
        
        return dataset
    
    def train_model(
        self,
        dataset: DatasetH,
        model_type: str = "lgb"
    ) -> Tuple[object, Dict]:
        """训练模型"""
        if model_type == "lgb":
            model_config = {
                "class": "LGBModel",
                "module_path": "qlib.contrib.model.gbdt",
                "kwargs": {
                    "loss": "mse",
                    "colsample_bytree": 0.8879,
                    "learning_rate": 0.0421,
                    "subsample": 0.8789,
                    "lambda_l1": 205.6999,
                    "lambda_l2": 580.9768,
                    "max_depth": 8,
                    "num_leaves": 210,
                    "num_threads": 20,
                    "verbosity": -1,
                    "early_stopping_rounds": 100,
                    "num_boost_round": 1000
                }
            }
        elif model_type == "dnn":
            model_config = {
                "class": "DNNModel",
                "module_path": "qlib.contrib.model.pytorch_nn",
                "kwargs": {
                    "n_epochs": 100,
                    "lr": 0.001,
                    "batch_size": 2000,
                    "early_stop": 20,
                    "optimizer": "adam",
                    "loss": "mse",
                    "hidden_size": [64, 64],
                    "dropout": 0.0
                }
            }
        else:
            raise ValueError(f"Unknown model type: {model_type}")
        
        # 初始化模型
        model = init_instance_by_config(model_config)
        
        # 训练模型
        logger.info(f"Training {model_type} model...")
        model.fit(dataset)
        
        # 预测
        pred_train = model.predict(dataset, segment="train")
        pred_valid = model.predict(dataset, segment="valid")
        pred_test = model.predict(dataset, segment="test")
        
        # 评估指标
        from qlib.contrib.evaluate import risk_analysis
        
        metrics = {
            "train": self._evaluate_predictions(pred_train),
            "valid": self._evaluate_predictions(pred_valid),
            "test": self._evaluate_predictions(pred_test)
        }
        
        logger.info("Model training completed", metrics=metrics)
        
        return model, metrics
    
    def _evaluate_predictions(self, predictions: pd.Series) -> Dict:
        """评估预测结果"""
        # 简单评估指标
        ic = predictions.groupby(level='datetime').apply(
            lambda x: x.corr(x.index.get_level_values('label'))
        ).mean()
        
        rank_ic = predictions.groupby(level='datetime').apply(
            lambda x: x.rank().corr(x.index.get_level_values('label').rank())
        ).mean()
        
        return {
            "ic": float(ic),
            "rank_ic": float(rank_ic),
            "ic_std": float(predictions.groupby(level='datetime').apply(
                lambda x: x.corr(x.index.get_level_values('label'))
            ).std()),
            "sharpe": float(ic / predictions.groupby(level='datetime').apply(
                lambda x: x.corr(x.index.get_level_values('label'))
            ).std()) if predictions.groupby(level='datetime').apply(
                lambda x: x.corr(x.index.get_level_values('label'))
            ).std() > 0 else 0
        }
    
    def backtest(
        self,
        model: object,
        dataset: DatasetH,
        strategy_config: Optional[Dict] = None
    ) -> Dict:
        """回测策略"""
        if strategy_config is None:
            strategy_config = {
                "topk": 50,
                "n_drop": 5,
                "verbose": False,
                "limit_threshold": 0.095,
                "account": 1000000,
                "benchmark": "SH000300",
                "deal_price": "close",
                "open_cost": 0.0005,
                "close_cost": 0.0015,
                "min_cost": 5
            }
        
        # 创建策略
        from qlib.contrib.strategy import TopkDropoutStrategy
        strategy = TopkDropoutStrategy(**strategy_config)
        
        # 创建执行器
        from qlib.backtest import executor
        executor_config = {
            "time_per_step": "day",
            "generate_portfolio_metrics": True
        }
        
        # 运行回测
        from qlib.contrib.evaluate import backtest as qlib_backtest
        portfolio_metrics, indicator = qlib_backtest(
            pred=model.predict(dataset, segment="test"),
            strategy=strategy,
            executor=executor,
            **executor_config
        )
        
        # 计算回测指标
        backtest_results = {
            "annual_return": float(indicator["annualized_return"]),
            "sharpe_ratio": float(indicator["information_ratio"]),
            "max_drawdown": float(indicator["max_drawdown"]),
            "win_rate": float(indicator.get("win_rate", 0)),
            "calmar_ratio": float(
                indicator["annualized_return"] / abs(indicator["max_drawdown"])
            ) if indicator["max_drawdown"] != 0 else 0
        }
        
        logger.info("Backtest completed", results=backtest_results)
        
        return backtest_results
    
    def save_model(
        self,
        model: object,
        metrics: Dict,
        backtest_results: Dict,
        model_name: str = "main_model"
    ):
        """保存模型"""
        # 生成版本号
        version = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        # 保存模型文件
        model_path = self.model_dir / f"{model_name}.pkl"
        with open(model_path, "wb") as f:
            pickle.dump(model, f)
        
        # 保存模型元数据
        metadata = {
            "version": version,
            "model_name": model_name,
            "training_time": datetime.now().isoformat(),
            "metrics": metrics,
            "backtest_results": backtest_results,
            "config": self.config
        }
        
        metadata_path = self.model_dir / f"{model_name}_metadata.json"
        with open(metadata_path, "w") as f:
            json.dump(metadata, f, indent=2)
        
        # 保存到版本历史
        version_dir = self.model_dir / "versions" / version
        version_dir.mkdir(parents=True, exist_ok=True)
        
        import shutil
        shutil.copy(model_path, version_dir / f"{model_name}.pkl")
        shutil.copy(metadata_path, version_dir / f"{model_name}_metadata.json")
        
        logger.info(f"Model saved: {model_name} v{version}")
    
    def run_training_pipeline(
        self,
        symbols: List[str],
        start_date: str,
        end_date: str,
        model_type: str = "lgb"
    ):
        """运行完整训练流程"""
        logger.info("Starting training pipeline...")
        
        # 1. 加载数据
        df = self.load_data_from_clickhouse(symbols, start_date, end_date)
        
        # 2. 准备数据集
        dataset = self.prepare_dataset(df)
        
        # 3. 训练模型
        model, metrics = self.train_model(dataset, model_type)
        
        # 4. 回测
        backtest_results = self.backtest(model, dataset)
        
        # 5. 保存模型
        self.save_model(model, metrics, backtest_results)
        
        logger.info("Training pipeline completed successfully")
        
        return {
            "metrics": metrics,
            "backtest": backtest_results
        }


def main():
    """主函数"""
    import yaml
    
    # 创建配置文件
    config = {
        "strategy_name": "momentum",
        "clickhouse": {
            "host": "localhost",
            "port": 9000,
            "database": "trading"
        },
        "qlib": {
            "provider_uri": "~/.qlib/qlib_data/us_data"
        }
    }
    
    config_path = Path("configs/qlib_config.yaml")
    config_path.parent.mkdir(exist_ok=True)
    
    with open(config_path, "w") as f:
        yaml.dump(config, f)
    
    # 初始化训练器
    trainer = QlibOfflineTrainer(str(config_path))
    
    # 运行训练
    symbols = ["AAPL", "GOOGL", "MSFT", "AMZN", "META"]
    results = trainer.run_training_pipeline(
        symbols=symbols,
        start_date="2024-01-01",
        end_date="2024-12-31",
        model_type="lgb"
    )
    
    print("Training Results:", results)


if __name__ == "__main__":
    import yaml
    main()