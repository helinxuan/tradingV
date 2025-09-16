#!/usr/bin/env python3
"""
直接训练Qlib模型并保存到统一目录
"""

import qlib
from qlib.constant import REG_US
from qlib.utils import init_instance_by_config
from qlib.workflow import R
from qlib.contrib.data.handler import Alpha158
from qlib.data.dataset import DatasetH
from qlib.contrib.model.gbdt import LGBModel
from pathlib import Path
from datetime import datetime
import pickle
import json

def train_and_export():
    """训练模型并直接保存到统一目录"""
    
    print("🚀 开始Qlib Alpha158标准训练...")
    
    # 初始化Qlib
    qlib.init(provider_uri='data/qlib_data_us_1d_latest', region=REG_US)
    print("✅ Qlib初始化完成")
    
    # 创建Alpha158数据处理器
    handler = Alpha158(
        instruments='nasdaq100',
        start_time='2020-01-01',
        end_time='2021-01-01',
        fit_start_time='2020-01-01',
        fit_end_time='2020-06-01'
    )
    print("✅ Alpha158处理器创建完成")
    
    # 创建数据集
    dataset = DatasetH(
        handler=handler,
        segments={
            'train': ['2020-01-01', '2020-08-31'],
            'valid': ['2020-09-01', '2020-10-31'],
            'test': ['2020-11-01', '2020-12-31']
        }
    )
    print("✅ 数据集创建完成")
    
    # 创建LightGBM模型
    model = LGBModel(
        loss='mse',
        colsample_bytree=0.8879,
        learning_rate=0.2,
        subsample=0.8789,
        lambda_l1=205.6999,
        lambda_l2=580.9768,
        max_depth=8,
        num_leaves=210,
        num_threads=20,
        verbose=-1
    )
    print("✅ LightGBM模型创建完成")
    
    # 训练模型
    print("🔥 开始训练模型...")
    model.fit(dataset)
    print("✅ 模型训练完成")
    
    # 创建输出目录
    timestamp = datetime.now().strftime("v%Y%m%d_%H%M%S")
    output_dir = Path("models/qlib_alpha158") / timestamp
    output_dir.mkdir(parents=True, exist_ok=True)
    print(f"📁 创建输出目录: {output_dir}")
    
    # 保存训练好的模型
    with open(output_dir / "model.pkl", 'wb') as f:
        pickle.dump(model, f)
    print("✅ 保存模型: model.pkl")
    
    # 保存数据处理器（用于特征计算）
    with open(output_dir / "handler.pkl", 'wb') as f:
        pickle.dump(handler, f)
    print("✅ 保存处理器: handler.pkl")
    
    # 保存数据集配置
    with open(output_dir / "dataset.pkl", 'wb') as f:
        pickle.dump(dataset, f)
    print("✅ 保存数据集: dataset.pkl")
    
    # 生成预测并保存
    print("📊 生成预测结果...")
    test_pred = model.predict(dataset, segment='test')
    with open(output_dir / "predictions.pkl", 'wb') as f:
        pickle.dump(test_pred, f)
    print("✅ 保存预测结果: predictions.pkl")
    
    # 创建元数据
    meta_data = {
        "model_type": "LGBModel",
        "feature_handler": "Alpha158",
        "feature_count": 158,
        "training_time": datetime.now().isoformat(),
        "qlib_version": "0.9.7",
        "description": "Qlib标准Alpha158 + LightGBM模型",
        "data_segments": {
            "train": ["2020-01-01", "2020-08-31"],
            "valid": ["2020-09-01", "2020-10-31"],
            "test": ["2020-11-01", "2020-12-31"]
        },
        "model_params": {
            "loss": "mse",
            "colsample_bytree": 0.8879,
            "learning_rate": 0.2,
            "subsample": 0.8789,
            "lambda_l1": 205.6999,
            "lambda_l2": 580.9768,
            "max_depth": 8,
            "num_leaves": 210,
            "num_threads": 20
        }
    }
    
    with open(output_dir / "meta.json", 'w', encoding='utf-8') as f:
        json.dump(meta_data, f, indent=2, ensure_ascii=False)
    print("✅ 保存元数据: meta.json")
    
    print(f"🎉 训练和导出完成！")
    print(f"📁 模型目录: {output_dir}")
    print(f"📊 特征数量: 158 (Alpha158)")
    print(f"🤖 模型类型: LightGBM")
    
    return output_dir

if __name__ == "__main__":
    model_dir = train_and_export()
    print(f"\n🎯 下一步：更新在线推理服务使用新模型")
    print(f"模型路径: {model_dir}")
