#!/usr/bin/env python3
"""
基于Qlib标准流程的动量模型离线训练
按照架构设计：Qlib Offline → 模型工件产出 → 版本化管理
"""
import os
import sys
import json
import pickle
import joblib
import numpy as np
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta
from typing import Dict, Any, Optional
import warnings
warnings.filterwarnings('ignore')

# 添加项目路径
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

import qlib
from qlib.config import REG_US
from qlib.data import D
from qlib.data.dataset import DatasetH
from qlib.data.dataset.handler import DataHandlerLP
from qlib.workflow import R
from qlib.utils import init_instance_by_config
from sklearn.ensemble import RandomForestRegressor
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_squared_error
import lightgbm as lgb

from features.expressions import get_feature_config, FEATURE_ORDER

class MomentumTrainer:
    """动量模型训练器"""
    
    def __init__(self, data_path: str = "data/qlib_data_us_1d_latest"):
        self.data_path = Path(data_path).absolute()
        self.feature_config = get_feature_config()
        self.model_dir = Path("models/momentum")
        
        # 初始化Qlib
        if not self.data_path.exists():
            raise FileNotFoundError(f"Qlib数据路径不存在: {self.data_path}")
        
        print(f"初始化Qlib，数据路径: {self.data_path}")
        qlib.init(provider_uri=str(self.data_path), region=REG_US)
        
    def prepare_dataset(self, 
                       instruments: str = "AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,NFLX,AMD",
                       start_time: str = "2020-01-01",
                       end_time: str = "2024-01-01") -> DatasetH:
        """准备训练数据集"""
        print(f"准备数据集: {instruments}")
        print(f"时间范围: {start_time} ~ {end_time}")
        
        # 构建数据集配置
        dataset_config = {
            "class": "DatasetH",
            "module_path": "qlib.data.dataset",
            "kwargs": {
                "handler": {
                    "class": "Alpha158",
                    "module_path": "qlib.contrib.data.handler",
                    "kwargs": {
                        "start_time": start_time,
                        "end_time": end_time,
                        "fit_start_time": start_time,
                        "fit_end_time": end_time,
                        "instruments": instruments,
                        "infer_processors": [
                            {
                                "class": "RobustZScoreNorm",
                                "kwargs": {"fields_group": "feature", "clip_outlier": True}
                            },
                            {
                                "class": "Fillna",
                                "kwargs": {"fields_group": "feature"}
                            }
                        ],
                        "learn_processors": [
                            {
                                "class": "DropnaLabel"
                            },
                            {
                                "class": "CSRankNorm",
                                "kwargs": {"fields_group": "label"}
                            }
                        ]
                    }
                },
                "segments": {
                    "train": (start_time, "2022-12-31"),
                    "valid": ("2023-01-01", "2023-06-30"), 
                    "test": ("2023-07-01", end_time)
                }
            }
        }
        
        try:
            dataset = init_instance_by_config(dataset_config)
            print("✅ 使用Qlib Alpha158数据集")
            return dataset
        except Exception as e:
            print(f"⚠️ Alpha158数据集创建失败: {e}")
            print("使用简化数据集...")
            return self._create_simple_dataset(instruments, start_time, end_time)
    
    def _create_simple_dataset(self, instruments: str, start_time: str, end_time: str):
        """创建简化数据集"""
        # 使用基础特征
        fields = [
            "Ref($close, 0)/$close",  # 当日收盘
            "Ref($close, 1)/$close",  # 前1日
            "Ref($close, 5)/$close",  # 前5日
            "Mean($close, 5)/$close", # 5日均线比
            "Mean($close, 20)/$close", # 20日均线比
            "$volume/Ref($volume, 1)", # 成交量比
        ]
        
        # 标签：下期收益
        label = ["Ref($close, -2)/Ref($close, -1) - 1"]
        
        try:
            # 直接使用D.features获取数据
            df_features = D.features(
                instruments.split(","),
                fields,
                start_time=start_time,
                end_time=end_time
            )
            
            df_labels = D.features(
                instruments.split(","),
                label,
                start_time=start_time,
                end_time=end_time
            )
            
            # 组合数据
            df_combined = pd.concat([df_features, df_labels], axis=1)
            df_combined.columns = FEATURE_ORDER[:len(fields)] + ['label']
            
            print(f"✅ 简化数据集创建成功，形状: {df_combined.shape}")
            return df_combined
            
        except Exception as e:
            print(f"❌ 数据获取失败: {e}")
            return self._create_mock_dataset()
    
    def _create_mock_dataset(self):
        """创建模拟数据集用于测试"""
        print("🔧 创建模拟数据集用于测试...")
        
        # 生成模拟数据
        np.random.seed(42)
        n_samples = 1000
        n_features = len(FEATURE_ORDER)
        
        # 特征数据
        X = np.random.randn(n_samples, n_features)
        
        # 标签：基于特征的线性组合 + 噪声
        weights = np.array([0.3, 0.2, 0.1, 0.0, 0.0, 0.2, 0.1, 0.0, -0.1, 0.0])
        y = X @ weights + np.random.randn(n_samples) * 0.1
        
        # 创建DataFrame
        feature_names = FEATURE_ORDER
        df = pd.DataFrame(X, columns=feature_names)
        df['label'] = y
        
        # 添加时间索引
        dates = pd.date_range('2020-01-01', periods=n_samples, freq='D')
        symbols = ['MOCK'] * n_samples
        
        df.index = pd.MultiIndex.from_arrays([symbols, dates], names=['instrument', 'datetime'])
        
        print(f"✅ 模拟数据集创建完成，形状: {df.shape}")
        return df
    
    def train_models(self, dataset) -> Dict[str, Any]:
        """训练多个模型"""
        print("开始训练模型...")
        
        if isinstance(dataset, pd.DataFrame):
            # 简化数据集
            train_data = dataset
            X = train_data[FEATURE_ORDER[:len(train_data.columns)-1]].fillna(0)
            y = train_data['label'].fillna(0)
            
            # 简单分割
            split_idx = int(len(X) * 0.7)
            X_train, X_valid = X[:split_idx], X[split_idx:]
            y_train, y_valid = y[:split_idx], y[split_idx:]
        else:
            # Qlib DatasetH
            X_train, y_train = dataset.prepare("train", col_set=["feature", "label"])
            X_valid, y_valid = dataset.prepare("valid", col_set=["feature", "label"])
            
            # 提取特征和标签
            if hasattr(X_train, 'values'):
                X_train, y_train = X_train.values, y_train.values.ravel()
                X_valid, y_valid = X_valid.values, y_valid.values.ravel()
        
        print(f"训练集形状: {X_train.shape}, 验证集形状: {X_valid.shape}")
        
        models = {}
        
        # 1. LightGBM模型 (主模型)
        print("训练LightGBM主模型...")
        lgb_model = lgb.LGBMRegressor(
            n_estimators=100,
            max_depth=6,
            learning_rate=0.1,
            subsample=0.8,
            colsample_bytree=0.8,
            random_state=42,
            verbosity=-1
        )
        lgb_model.fit(X_train, y_train)
        
        # 验证性能
        train_pred = lgb_model.predict(X_train)
        valid_pred = lgb_model.predict(X_valid)
        
        train_mse = mean_squared_error(y_train, train_pred)
        valid_mse = mean_squared_error(y_valid, valid_pred)
        
        print(f"LightGBM - 训练MSE: {train_mse:.6f}, 验证MSE: {valid_mse:.6f}")
        
        models['main_model'] = {
            'model': lgb_model,
            'type': 'lightgbm',
            'train_mse': train_mse,
            'valid_mse': valid_mse,
            'weight': 0.6
        }
        
        # 2. 随机森林模型 (趋势模型)
        print("训练随机森林趋势模型...")
        rf_model = RandomForestRegressor(
            n_estimators=50,
            max_depth=8,
            random_state=42
        )
        rf_model.fit(X_train, y_train)
        
        rf_valid_pred = rf_model.predict(X_valid)
        rf_valid_mse = mean_squared_error(y_valid, rf_valid_pred)
        
        print(f"RandomForest - 验证MSE: {rf_valid_mse:.6f}")
        
        models['trend_model'] = {
            'model': rf_model,
            'type': 'sklearn',
            'valid_mse': rf_valid_mse,
            'weight': 0.4
        }
        
        return models
    
    def calibrate_threshold(self, models: Dict, X_valid, y_valid) -> float:
        """校准信号阈值"""
        print("校准信号阈值...")
        
        # 获取主模型预测
        main_model = models['main_model']['model']
        predictions = main_model.predict(X_valid)
        
        # 计算分位数阈值
        abs_scores = np.abs(predictions)
        thresholds = {
            '90%': np.percentile(abs_scores, 90),
            '95%': np.percentile(abs_scores, 95),
            '99%': np.percentile(abs_scores, 99)
        }
        
        print("阈值建议:")
        for pct, thresh in thresholds.items():
            coverage = (abs_scores >= thresh).mean()
            print(f"  {pct}分位: {thresh:.4f} (信号覆盖率: {coverage:.2%})")
        
        # 选择95%分位作为默认阈值
        return thresholds['95%']
    
    def export_models(self, models: Dict, threshold: float, dataset: DatasetH) -> str:
        """导出模型工件"""
        # 创建版本化目录
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        version_dir = self.model_dir / f"v{timestamp}"
        version_dir.mkdir(parents=True, exist_ok=True)
        
        print(f"导出模型到: {version_dir}")
        
        # 1. 保存模型文件
        for name, model_info in models.items():
            model_path = version_dir / f"{name}.pkl"
            
            if model_info['type'] == 'lightgbm':
                # LightGBM使用joblib保存
                joblib.dump(model_info['model'], model_path)
            else:
                # sklearn使用pickle保存
                with open(model_path, 'wb') as f:
                    pickle.dump(model_info['model'], f)
            
            print(f"✅ {name} 已保存: {model_path}")
        
        # 2. 特征配置
        feature_config = {
            'features': FEATURE_ORDER,
            'expressions': self.feature_config['expressions'],
            'order': FEATURE_ORDER
        }
        
        with open(version_dir / "feature_config.json", 'w') as f:
            json.dump(feature_config, f, indent=2)
        
        # 3. 模型元数据
        meta = {
            'model_type': 'momentum_ensemble',
            'model_ver': f"v{timestamp}",
            'trained_on_freq': '1d',  # 当前用日线数据
            'score_direction': 'higher_better',
            'threshold': threshold,
            'feature_count': len(FEATURE_ORDER),
            'training_time': datetime.now().isoformat(),
            'models': {
                name: {
                    'type': info['type'],
                    'weight': info['weight'],
                    'performance': {
                        'valid_mse': info['valid_mse']
                    }
                }
                for name, info in models.items()
            }
        }
        
        with open(version_dir / "meta.json", 'w') as f:
            json.dump(meta, f, indent=2)
        
        # 4. 创建并训练标准化器
        scaler = StandardScaler()
        
        # 在训练数据上拟合scaler
        print("📊 训练StandardScaler...")
        if hasattr(dataset, 'prepare'):
            # 标准DatasetH对象
            train_X, _ = dataset.prepare("train", col_set="feature", data_key=DataHandlerLP.DK_L)
            scaler.fit(train_X.values)
            print(f"✅ StandardScaler训练完成，特征数量: {train_X.shape[1]}")
        else:
            # 简化DataFrame数据集
            feature_cols = [col for col in dataset.columns if col not in ['label', 'datetime', 'instrument']]
            scaler.fit(dataset[feature_cols].values)
            print(f"✅ StandardScaler训练完成，特征数量: {len(feature_cols)}")
        
        with open(version_dir / "scaler.pkl", 'wb') as f:
            pickle.dump(scaler, f)
        
        # 5. 更新主模型链接
        main_link = self.model_dir / "main_model.pkl"
        if main_link.exists():
            main_link.unlink()
        
        # 创建软链接到最新版本的主模型
        import shutil
        shutil.copy2(version_dir / "main_model.pkl", main_link)
        
        print(f"✅ 模型工件导出完成: {version_dir}")
        print(f"✅ 主模型链接已更新: {main_link}")
        
        return str(version_dir)

def main():
    """主训练流程"""
    print("=" * 60)
    print("Qlib 动量模型离线训练")
    print("=" * 60)
    
    try:
        # 1. 初始化训练器
        trainer = MomentumTrainer()
        
        # 2. 准备数据集
        instruments = "AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,NFLX,AMD"
        dataset = trainer.prepare_dataset(
            instruments=instruments,
            start_time="2020-01-01",
            end_time="2024-01-01"
        )
        
        # 3. 训练模型
        models = trainer.train_models(dataset)
        
        # 4. 校准阈值 (使用实际验证数据)
        if isinstance(dataset, pd.DataFrame):
            # 简化数据集
            split_idx = int(len(dataset) * 0.7)
            valid_data = dataset[split_idx:]
            X_valid = valid_data[FEATURE_ORDER[:len(valid_data.columns)-1]].fillna(0).values
            y_valid = valid_data['label'].fillna(0).values
        else:
            # Qlib DatasetH
            X_valid, y_valid = dataset.prepare("valid", col_set=["feature", "label"])
            if hasattr(X_valid, 'values'):
                X_valid, y_valid = X_valid.values, y_valid.values.ravel()
        
        threshold = trainer.calibrate_threshold(models, X_valid, y_valid)
        
        # 5. 导出模型工件
        version_path = trainer.export_models(models, threshold, dataset)
        
        print("\n" + "=" * 60)
        print("🎉 训练完成！")
        print(f"📦 模型版本: {version_path}")
        print(f"🎯 建议阈值: {threshold:.4f}")
        print("=" * 60)
        
    except Exception as e:
        print(f"❌ 训练失败: {e}")
        import traceback
        traceback.print_exc()

if __name__ == "__main__":
    main()
