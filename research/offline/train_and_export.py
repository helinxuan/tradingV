#!/usr/bin/env python3
"""
标准Qlib离线训练与模型导出脚本（与架构一致）
 - 使用Alpha158 + LightGBM
 - 训练完成后导出到 models/qlib_alpha158/vYYYYMMDD_HHMMSS/
"""

import os
import json
import pickle
from pathlib import Path
from datetime import datetime

import qlib
from qlib.utils import init_instance_by_config
from qlib.workflow import R


def train_and_export():
    # 1) 初始化Qlib
    qlib.init(provider_uri="data/qlib_data_us_1d_latest", region="us")

    # 2) 构建Dataset（Alpha158）
    handler_config = {
        "class": "Alpha158",
        "module_path": "qlib.contrib.data.handler",
        "kwargs": {
            "instruments": "nasdaq100",
            "start_time": "2019-01-01",
            "end_time": "2020-01-01",
            "fit_start_time": "2019-01-01",
            "fit_end_time": "2019-06-01",
        },
    }

    dataset_config = {
        "class": "DatasetH",
        "module_path": "qlib.data.dataset",
        "kwargs": {
            "handler": handler_config,
            "segments": {
                "train": ["2019-01-01", "2019-06-30"],
                "valid": ["2019-07-01", "2019-09-30"],
                "test": ["2019-10-01", "2019-12-31"],
            },
        },
    }

    # 3) 构建模型（LightGBM）
    model_config = {
        "class": "LGBModel",
        "module_path": "qlib.contrib.model.gbdt",
        "kwargs": {
            "loss": "mse",
            "learning_rate": 0.1,
            "num_leaves": 31,
            "verbose": -1,
        },
    }

    dataset = init_instance_by_config(dataset_config)
    model = init_instance_by_config(model_config)

    # 4) 训练并导出
    with R.start(experiment_name="qlib_alpha158_training_export"):
        model.fit(dataset)

        # 版本化目录
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_dir = Path("models/qlib_alpha158") / f"v{timestamp}"
        output_dir.mkdir(parents=True, exist_ok=True)

        # 保存模型
        with open(output_dir / "model.pkl", "wb") as f:
            pickle.dump(model, f)

        # 保存处理器
        # DatasetH(kwargs.handler) 在init_instance_by_config时会构造成对象
        # 这里通过dataset.handler访问
        with open(output_dir / "handler.pkl", "wb") as f:
            pickle.dump(dataset.handler, f)

        # 保存数据集（可选）
        with open(output_dir / "dataset.pkl", "wb") as f:
            pickle.dump(dataset, f)

        # 预测并保存
        test_pred = model.predict(dataset, segment="test")
        with open(output_dir / "predictions.pkl", "wb") as f:
            pickle.dump(test_pred, f)

        # 元数据
        meta = {
            "model_type": model_config["class"],
            "feature_handler": handler_config["class"],
            "training_time": datetime.now().isoformat(),
            "qlib_version": qlib.__version__,
            "description": "Qlib标准Alpha158 + LightGBM",
            "segments": dataset_config["kwargs"]["segments"],
        }
        with open(output_dir / "meta.json", "w") as f:
            json.dump(meta, f, indent=2)

        # Windows 控制台可能不支持emoji，使用纯文本避免编码错误
        print("Export completed:", output_dir)
        return output_dir


if __name__ == "__main__":
    train_and_export()


