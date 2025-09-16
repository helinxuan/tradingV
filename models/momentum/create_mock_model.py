#!/usr/bin/env python3
"""
创建模拟模型用于测试Qlib Online Service
"""
import pickle
import numpy as np
from pathlib import Path
from mock_model import MockMomentumModel

def create_mock_models():
    """创建模拟模型文件"""
    model_dir = Path("models/momentum")
    model_dir.mkdir(exist_ok=True)
    
    # 主模型
    main_model = MockMomentumModel()
    with open(model_dir / "main_model.pkl", "wb") as f:
        pickle.dump(main_model, f)
    print(f"✅ 主模型已保存: {model_dir / 'main_model.pkl'}")
    
    # 趋势模型
    trend_model = MockMomentumModel()
    trend_model.weights = {
        'returns_1': 0.1,
        'returns_5': 0.4,
        'returns_20': 0.3,
        'ma_ratio': 0.2,
        'volume_ratio': 0.0,
        'rsi': 0.0
    }
    with open(model_dir / "trend_model.pkl", "wb") as f:
        pickle.dump(trend_model, f)
    print(f"✅ 趋势模型已保存: {model_dir / 'trend_model.pkl'}")
    
    # 成交量模型
    volume_model = MockMomentumModel()
    volume_model.weights = {
        'returns_1': 0.0,
        'returns_5': 0.1,
        'returns_20': 0.0,
        'ma_ratio': 0.1,
        'volume_ratio': 0.6,
        'rsi': 0.2
    }
    with open(model_dir / "volume_model.pkl", "wb") as f:
        pickle.dump(volume_model, f)
    print(f"✅ 成交量模型已保存: {model_dir / 'volume_model.pkl'}")
    
    # 模型配置
    import json
    config = {
        "main_model": {
            "type": "momentum",
            "features": ["returns_1", "returns_5", "returns_20", "ma_ratio", "volume_ratio", "rsi"],
            "weight": 0.6
        },
        "trend_model": {
            "type": "trend",
            "features": ["returns_1", "returns_5", "returns_20", "ma_ratio"],
            "weight": 0.2
        },
        "volume_model": {
            "type": "volume",
            "features": ["volume_ratio", "rsi"],
            "weight": 0.2
        }
    }
    
    with open(model_dir / "model_config.json", "w") as f:
        json.dump(config, f, indent=2)
    print(f"✅ 模型配置已保存: {model_dir / 'model_config.json'}")
    
    print("\n🎉 模拟模型创建完成！")

if __name__ == "__main__":
    create_mock_models()
