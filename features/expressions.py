#!/usr/bin/env python3
"""
特征表达式定义 - 在线/离线统一真源
按照Qlib标准表达式语法定义特征计算规则
"""

# 基础特征表达式 (Qlib Expression Language)
FEATURE_EXPRESSIONS = {
    # 收益率特征
    'returns_1': 'Ref($close, 0) / Ref($close, 1) - 1',
    'returns_5': 'Ref($close, 0) / Ref($close, 5) - 1', 
    'returns_20': 'Ref($close, 0) / Ref($close, 20) - 1',
    
    # 移动平均特征
    'ma_5': 'Mean($close, 5)',
    'ma_20': 'Mean($close, 20)',
    'ma_ratio': 'Mean($close, 5) / Mean($close, 20) - 1',
    
    # 成交量特征
    'volume_ratio': '$volume / Mean($volume, 20)',
    'vwap_ratio': '$vwap / $close - 1',
    
    # 波动率特征
    'volatility': 'Std(Ref($close, 0) / Ref($close, 1) - 1, 20)',
    
    # RSI特征
    'rsi': 'RSI($close, 14) / 100 - 0.5'  # 归一化到[-0.5, 0.5]
}

# 特征顺序 - 在线/离线必须严格一致
FEATURE_ORDER = [
    'returns_1', 'returns_5', 'returns_20',
    'ma_5', 'ma_20', 'ma_ratio', 
    'volume_ratio', 'vwap_ratio', 
    'volatility', 'rsi'
]

# 标签定义 (用于离线训练)
LABEL_EXPRESSIONS = {
    # 下期收益率
    'label': 'Ref($close, -1) / Ref($close, 0) - 1'
}

def get_feature_config():
    """获取特征配置"""
    return {
        'expressions': FEATURE_EXPRESSIONS,
        'order': FEATURE_ORDER,
        'labels': LABEL_EXPRESSIONS
    }

def validate_feature_order(features_df):
    """验证特征DataFrame的列顺序"""
    expected_cols = FEATURE_ORDER
    actual_cols = list(features_df.columns)
    
    if actual_cols != expected_cols:
        raise ValueError(f"特征顺序不匹配!\n期望: {expected_cols}\n实际: {actual_cols}")
    
    return True
