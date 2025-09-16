#!/usr/bin/env python3
"""
模拟模型类定义
"""
import numpy as np

class MockMomentumModel:
    """模拟动量模型"""
    
    def __init__(self):
        self.name = "Mock Momentum Model"
        self.version = "1.0.0"
        # 模拟特征权重
        self.weights = {
            'returns_1': 0.2,
            'returns_5': 0.3, 
            'returns_20': 0.1,
            'ma_ratio': 0.2,
            'volume_ratio': 0.1,
            'rsi': -0.1
        }
    
    def predict(self, features):
        """预测函数"""
        # 简单的线性组合
        if len(features.shape) == 1:
            features = features.reshape(1, -1)
        
        predictions = []
        for row in features:
            # 模拟预测：基于特征的简单加权
            score = 0.0
            for i, (feature_name, weight) in enumerate(self.weights.items()):
                if i < len(row):
                    score += row[i] * weight
            
            # 添加一些随机性
            score += np.random.normal(0, 0.1)
            
            # 限制在 [-1, 1] 范围
            score = np.tanh(score)
            predictions.append(score)
        
        return np.array(predictions)
    
    def predict_proba(self, features):
        """预测概率（兼容性）"""
        scores = self.predict(features)
        # 转换为概率格式
        probs = []
        for score in scores:
            prob_pos = (score + 1) / 2  # 转换到 [0, 1]
            probs.append([1 - prob_pos, prob_pos])
        return np.array(probs)
