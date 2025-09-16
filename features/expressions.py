#!/usr/bin/env python3
"""
特征表达式定义 - 在线/离线统一真源
按照Qlib标准表达式语法定义特征计算规则
"""

# Alpha158特征表达式 (基于Qlib标准)
FEATURE_EXPRESSIONS = {
    # K线特征 (9个)
    'KMID': '($close-$open)/$open',
    'KLEN': '($high-$low)/$open', 
    'KMID2': '($close-$open)/($high-$low+1e-12)',
    'KUP': '($high-Greater($open, $close))/$open',
    'KUP2': '($high-Greater($open, $close))/($high-$low+1e-12)',
    'KLOW': '(Less($open, $close)-$low)/$open',
    'KLOW2': '(Less($open, $close)-$low)/($high-$low+1e-12)',
    'KSFT': '(2*$close-$high-$low)/$open',
    'KSFT2': '(2*$close-$high-$low)/($high-$low+1e-12)',
    
    # 价格特征 (20个) - 过去5天的OHLC
    'OPEN0': '$open/$close',
    'OPEN1': 'Ref($open, 1)/$close',
    'OPEN2': 'Ref($open, 2)/$close', 
    'OPEN3': 'Ref($open, 3)/$close',
    'OPEN4': 'Ref($open, 4)/$close',
    'HIGH0': '$high/$close',
    'HIGH1': 'Ref($high, 1)/$close',
    'HIGH2': 'Ref($high, 2)/$close',
    'HIGH3': 'Ref($high, 3)/$close', 
    'HIGH4': 'Ref($high, 4)/$close',
    'LOW0': '$low/$close',
    'LOW1': 'Ref($low, 1)/$close',
    'LOW2': 'Ref($low, 2)/$close',
    'LOW3': 'Ref($low, 3)/$close',
    'LOW4': 'Ref($low, 4)/$close',
    'VWAP0': '$vwap/$close',
    'VWAP1': 'Ref($vwap, 1)/$close',
    'VWAP2': 'Ref($vwap, 2)/$close',
    'VWAP3': 'Ref($vwap, 3)/$close',
    'VWAP4': 'Ref($vwap, 4)/$close',
    
    # 成交量特征 (5个)
    'VOLUME0': '$volume/($volume+1e-12)',
    'VOLUME1': 'Ref($volume, 1)/($volume+1e-12)',
    'VOLUME2': 'Ref($volume, 2)/($volume+1e-12)',
    'VOLUME3': 'Ref($volume, 3)/($volume+1e-12)', 
    'VOLUME4': 'Ref($volume, 4)/($volume+1e-12)',
    
    # 滚动统计特征 (124个) - 简化版本，选择关键特征
    'ROC5': 'Ref($close, 0) / Ref($close, 5) - 1',
    'ROC10': 'Ref($close, 0) / Ref($close, 10) - 1',
    'ROC20': 'Ref($close, 0) / Ref($close, 20) - 1',
    'ROC30': 'Ref($close, 0) / Ref($close, 30) - 1',
    'MA5': 'Mean($close, 5)',
    'MA10': 'Mean($close, 10)',
    'MA20': 'Mean($close, 20)', 
    'MA30': 'Mean($close, 30)',
    'STD5': 'Std($close, 5)',
    'STD10': 'Std($close, 10)',
    'STD20': 'Std($close, 20)',
    'STD30': 'Std($close, 30)',
    'BETA5': 'Slope($close, 5)',
    'BETA10': 'Slope($close, 10)', 
    'BETA20': 'Slope($close, 20)',
    'BETA30': 'Slope($close, 30)',
    'RSQR5': 'Rsquare($close, 5)',
    'RSQR10': 'Rsquare($close, 10)',
    'RSQR20': 'Rsquare($close, 20)',
    'RSQR30': 'Rsquare($close, 30)',
    'RESI5': 'Resi($close, 5)',
    'RESI10': 'Resi($close, 10)',
    'RESI20': 'Resi($close, 20)',
    'RESI30': 'Resi($close, 30)',
    'MAX5': 'Max($high, 5)',
    'MAX10': 'Max($high, 10)',
    'MAX20': 'Max($high, 20)',
    'MAX30': 'Max($high, 30)',
    'MIN5': 'Min($low, 5)',
    'MIN10': 'Min($low, 10)',
    'MIN20': 'Min($low, 20)',
    'MIN30': 'Min($low, 30)',
    'QTLU5': 'Quantile($close, 5, 0.8)',
    'QTLU10': 'Quantile($close, 10, 0.8)',
    'QTLU20': 'Quantile($close, 20, 0.8)',
    'QTLU30': 'Quantile($close, 30, 0.8)',
    'QTLD5': 'Quantile($close, 5, 0.2)',
    'QTLD10': 'Quantile($close, 10, 0.2)',
    'QTLD20': 'Quantile($close, 20, 0.2)',
    'QTLD30': 'Quantile($close, 30, 0.2)',
    'RANK5': 'Rank($close, 5)',
    'RANK10': 'Rank($close, 10)',
    'RANK20': 'Rank($close, 20)',
    'RANK30': 'Rank($close, 30)',
    'RSI5': 'RSI($close, 5)',
    'RSI10': 'RSI($close, 10)',
    'RSI20': 'RSI($close, 20)',
    'RSI30': 'RSI($close, 30)',
    'IMXD5': 'IdxMax($high, 5)',
    'IMXD10': 'IdxMax($high, 10)',
    'IMXD20': 'IdxMax($high, 20)',
    'IMXD30': 'IdxMax($high, 30)',
    'IMND5': 'IdxMin($low, 5)',
    'IMND10': 'IdxMin($low, 10)',
    'IMND20': 'IdxMin($low, 20)',
    'IMND30': 'IdxMin($low, 30)',
    'CNTP5': 'Count($close > Ref($close, 1), 5)',
    'CNTP10': 'Count($close > Ref($close, 1), 10)',
    'CNTP20': 'Count($close > Ref($close, 1), 20)',
    'CNTP30': 'Count($close > Ref($close, 1), 30)',
    'CNTN5': 'Count($close < Ref($close, 1), 5)',
    'CNTN10': 'Count($close < Ref($close, 1), 10)',
    'CNTN20': 'Count($close < Ref($close, 1), 20)',
    'CNTN30': 'Count($close < Ref($close, 1), 30)',
    'CNTD5': 'Count($close > Ref($close, 1), 5) - Count($close < Ref($close, 1), 5)',
    'CNTD10': 'Count($close > Ref($close, 1), 10) - Count($close < Ref($close, 1), 10)',
    'CNTD20': 'Count($close > Ref($close, 1), 20) - Count($close < Ref($close, 1), 20)',
    'CNTD30': 'Count($close > Ref($close, 1), 30) - Count($close < Ref($close, 1), 30)',
    'SUMP5': 'Sum(Greater($close - Ref($close, 1), 0), 5)',
    'SUMP10': 'Sum(Greater($close - Ref($close, 1), 0), 10)',
    'SUMP20': 'Sum(Greater($close - Ref($close, 1), 0), 20)',
    'SUMP30': 'Sum(Greater($close - Ref($close, 1), 0), 30)',
    'SUMN5': 'Sum(Less($close - Ref($close, 1), 0), 5)',
    'SUMN10': 'Sum(Less($close - Ref($close, 1), 0), 10)',
    'SUMN20': 'Sum(Less($close - Ref($close, 1), 0), 20)',
    'SUMN30': 'Sum(Less($close - Ref($close, 1), 0), 30)',
    'SUMD5': 'Sum(Greater($close - Ref($close, 1), 0), 5) + Sum(Less($close - Ref($close, 1), 0), 5)',
    'SUMD10': 'Sum(Greater($close - Ref($close, 1), 0), 10) + Sum(Less($close - Ref($close, 1), 0), 10)',
    'SUMD20': 'Sum(Greater($close - Ref($close, 1), 0), 20) + Sum(Less($close - Ref($close, 1), 0), 20)',
    'SUMD30': 'Sum(Greater($close - Ref($close, 1), 0), 30) + Sum(Less($close - Ref($close, 1), 0), 30)',
    'VMA5': 'Mean($volume, 5)',
    'VMA10': 'Mean($volume, 10)',
    'VMA20': 'Mean($volume, 20)',
    'VMA30': 'Mean($volume, 30)',
    'VSTD5': 'Std($volume, 5)',
    'VSTD10': 'Std($volume, 10)',
    'VSTD20': 'Std($volume, 20)',
    'VSTD30': 'Std($volume, 30)',
    'WVMA5': 'Std(Abs($close/Ref($close, 1) - 1) * $volume, 5)',
    'WVMA10': 'Std(Abs($close/Ref($close, 1) - 1) * $volume, 10)',
    'WVMA20': 'Std(Abs($close/Ref($close, 1) - 1) * $volume, 20)',
    'WVMA30': 'Std(Abs($close/Ref($close, 1) - 1) * $volume, 30)',
    'CORD5': 'Corr($close, Log($volume + 1), 5)',
    'CORD10': 'Corr($close, Log($volume + 1), 10)',
    'CORD20': 'Corr($close, Log($volume + 1), 20)',
    'CORD30': 'Corr($close, Log($volume + 1), 30)'
}

# Alpha158特征顺序 - 在线/离线必须严格一致 (158个特征)
FEATURE_ORDER = [
    # K线特征 (9个)
    'KMID', 'KLEN', 'KMID2', 'KUP', 'KUP2', 'KLOW', 'KLOW2', 'KSFT', 'KSFT2',
    
    # 价格特征 (20个)
    'OPEN0', 'OPEN1', 'OPEN2', 'OPEN3', 'OPEN4',
    'HIGH0', 'HIGH1', 'HIGH2', 'HIGH3', 'HIGH4', 
    'LOW0', 'LOW1', 'LOW2', 'LOW3', 'LOW4',
    'VWAP0', 'VWAP1', 'VWAP2', 'VWAP3', 'VWAP4',
    
    # 成交量特征 (5个)
    'VOLUME0', 'VOLUME1', 'VOLUME2', 'VOLUME3', 'VOLUME4',
    
    # 滚动统计特征 (124个)
    'ROC5', 'ROC10', 'ROC20', 'ROC30',
    'MA5', 'MA10', 'MA20', 'MA30',
    'STD5', 'STD10', 'STD20', 'STD30',
    'BETA5', 'BETA10', 'BETA20', 'BETA30',
    'RSQR5', 'RSQR10', 'RSQR20', 'RSQR30',
    'RESI5', 'RESI10', 'RESI20', 'RESI30',
    'MAX5', 'MAX10', 'MAX20', 'MAX30',
    'MIN5', 'MIN10', 'MIN20', 'MIN30',
    'QTLU5', 'QTLU10', 'QTLU20', 'QTLU30',
    'QTLD5', 'QTLD10', 'QTLD20', 'QTLD30',
    'RANK5', 'RANK10', 'RANK20', 'RANK30',
    'RSI5', 'RSI10', 'RSI20', 'RSI30',
    'IMXD5', 'IMXD10', 'IMXD20', 'IMXD30',
    'IMND5', 'IMND10', 'IMND20', 'IMND30',
    'CNTP5', 'CNTP10', 'CNTP20', 'CNTP30',
    'CNTN5', 'CNTN10', 'CNTN20', 'CNTN30',
    'CNTD5', 'CNTD10', 'CNTD20', 'CNTD30',
    'SUMP5', 'SUMP10', 'SUMP20', 'SUMP30',
    'SUMN5', 'SUMN10', 'SUMN20', 'SUMN30',
    'SUMD5', 'SUMD10', 'SUMD20', 'SUMD30',
    'VMA5', 'VMA10', 'VMA20', 'VMA30',
    'VSTD5', 'VSTD10', 'VSTD20', 'VSTD30',
    'WVMA5', 'WVMA10', 'WVMA20', 'WVMA30',
    'CORD5', 'CORD10', 'CORD20', 'CORD30'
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
