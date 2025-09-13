#!/usr/bin/env python3
"""
Qlib 数据服务 - 离线数据集成方案

功能：
1. 检查 Qlib 数据可用性
2. 数据加载和转换
3. 提供统一的数据接口
4. 支持 A股/美股数据切换
"""

import os
import sys
import struct
import numpy as np
import pandas as pd
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union
from datetime import datetime, timedelta
from dataclasses import dataclass
import logging

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

logger = logging.getLogger(__name__)


@dataclass
class QlibDataConfig:
    """Qlib 数据配置"""
    data_dir: Path = Path("data/qlib_bin")
    market: str = "cn"  # cn for A股, us for 美股
    freq: str = "day"  # day or 1min
    features: List[str] = None
    
    def __post_init__(self):
        if self.features is None:
            self.features = ["open", "high", "low", "close", "volume", "amount", "vwap"]


class QlibDataReader:
    """Qlib 二进制数据读取器"""
    
    def __init__(self, data_dir: Path):
        self.data_dir = data_dir
        self.calendar = self._load_calendar()
        
    def _load_calendar(self) -> pd.DatetimeIndex:
        """加载交易日历"""
        calendar_file = self.data_dir / "calendars" / "day.txt"
        if not calendar_file.exists():
            raise FileNotFoundError(f"Calendar file not found: {calendar_file}")
        
        with open(calendar_file, 'r') as f:
            dates = [pd.Timestamp(line.strip()) for line in f]
        
        return pd.DatetimeIndex(dates)
    
    def read_bin_file(self, file_path: Path) -> np.ndarray:
        """读取 Qlib 二进制文件"""
        if not file_path.exists():
            raise FileNotFoundError(f"Data file not found: {file_path}")
        
        with open(file_path, 'rb') as f:
            data = f.read()
        
        # Qlib 使用 float32 存储数据
        values = np.frombuffer(data, dtype=np.float32)
        return values
    
    def load_stock_data(
        self, 
        symbol: str, 
        features: List[str],
        start_date: Optional[str] = None,
        end_date: Optional[str] = None
    ) -> pd.DataFrame:
        """加载单个股票数据"""
        
        stock_dir = self.data_dir / "features" / symbol
        if not stock_dir.exists():
            raise ValueError(f"Stock data not found: {symbol}")
        
        data_dict = {}
        
        for feature in features:
            file_path = stock_dir / f"{feature}.day.bin"
            if file_path.exists():
                values = self.read_bin_file(file_path)
                data_dict[feature] = values[:len(self.calendar)]
        
        # 创建 DataFrame
        df = pd.DataFrame(data_dict, index=self.calendar[:len(values)])
        
        # 过滤日期范围
        if start_date:
            df = df[df.index >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df.index <= pd.Timestamp(end_date)]
        
        return df
    
    def get_stock_list(self, pattern: Optional[str] = None) -> List[str]:
        """获取股票列表"""
        features_dir = self.data_dir / "features"
        if not features_dir.exists():
            return []
        
        stocks = [d.name for d in features_dir.iterdir() if d.is_dir()]
        
        if pattern:
            # 过滤股票代码
            if pattern == "cn_main":  # A股主板
                stocks = [s for s in stocks if s.startswith(("sh60", "sz00", "sz30"))]
            elif pattern == "index":  # 指数
                stocks = [s for s in stocks if s.startswith(("sh000", "sz399"))]
        
        return sorted(stocks)


class QlibDataService:
    """
    Qlib 数据服务 - 提供统一的数据接口
    """
    
    def __init__(self, config: QlibDataConfig):
        self.config = config
        self.reader = QlibDataReader(config.data_dir)
        self.cache = {}  # 数据缓存
        
        # 检查数据可用性
        self._check_data_availability()
    
    def _check_data_availability(self):
        """检查数据可用性"""
        logger.info("Checking Qlib data availability...")
        
        # 检查目录结构
        required_dirs = ["calendars", "features", "instruments"]
        for dir_name in required_dirs:
            dir_path = self.config.data_dir / dir_name
            if not dir_path.exists():
                logger.warning(f"Missing directory: {dir_path}")
            else:
                logger.info(f"✓ Found: {dir_path}")
        
        # 检查交易日历
        calendar = self.reader.calendar
        logger.info(f"Calendar range: {calendar[0].date()} to {calendar[-1].date()}")
        logger.info(f"Total trading days: {len(calendar)}")
        
        # 检查股票数量
        stocks = self.reader.get_stock_list()
        logger.info(f"Total stocks: {len(stocks)}")
        
        # 检查市场类型
        if any(s.startswith(("sh", "sz")) for s in stocks[:10]):
            self.config.market = "cn"
            logger.info("Market type: A股 (Chinese A-shares)")
        else:
            self.config.market = "us"
            logger.info("Market type: US stocks")
    
    def get_market_data(
        self,
        symbols: Union[str, List[str]],
        start_date: str,
        end_date: str,
        features: Optional[List[str]] = None
    ) -> pd.DataFrame:
        """
        获取市场数据
        
        Args:
            symbols: 股票代码或列表
            start_date: 开始日期
            end_date: 结束日期
            features: 特征列表
        
        Returns:
            多层索引 DataFrame (date, symbol)
        """
        if isinstance(symbols, str):
            symbols = [symbols]
        
        if features is None:
            features = self.config.features
        
        # 加载数据
        dfs = []
        for symbol in symbols:
            try:
                df = self.reader.load_stock_data(symbol, features, start_date, end_date)
                df['symbol'] = symbol
                dfs.append(df)
            except Exception as e:
                logger.warning(f"Failed to load {symbol}: {e}")
        
        if not dfs:
            return pd.DataFrame()
        
        # 合并数据
        result = pd.concat(dfs)
        result = result.reset_index().set_index(['index', 'symbol'])
        result.index.names = ['date', 'symbol']
        
        return result
    
    def get_stock_pool(
        self,
        date: str,
        pool_name: str = "all"
    ) -> List[str]:
        """
        获取股票池
        
        Args:
            date: 日期
            pool_name: 股票池名称 (all, cn_main, index等)
        
        Returns:
            股票代码列表
        """
        if pool_name == "all":
            return self.reader.get_stock_list()
        else:
            return self.reader.get_stock_list(pattern=pool_name)
    
    def convert_to_kafka_format(
        self,
        df: pd.DataFrame,
        symbol: str
    ) -> List[Dict]:
        """
        将数据转换为 Kafka 消息格式
        
        Args:
            df: 股票数据 DataFrame
            symbol: 股票代码
        
        Returns:
            Kafka 消息列表
        """
        messages = []
        
        for timestamp, row in df.iterrows():
            message = {
                "symbol": symbol,
                "timestamp": timestamp.isoformat(),
                "open": float(row.get("open", 0)),
                "high": float(row.get("high", 0)),
                "low": float(row.get("low", 0)),
                "close": float(row.get("close", 0)),
                "volume": int(row.get("volume", 0)),
                "amount": float(row.get("amount", 0)),
                "vwap": float(row.get("vwap", 0))
            }
            messages.append(message)
        
        return messages
    
    def get_latest_data(
        self,
        symbols: List[str],
        lookback_days: int = 30
    ) -> pd.DataFrame:
        """
        获取最新数据
        
        Args:
            symbols: 股票列表
            lookback_days: 回看天数
        
        Returns:
            最新数据 DataFrame
        """
        end_date = self.reader.calendar[-1].strftime("%Y-%m-%d")
        start_date = (self.reader.calendar[-1] - timedelta(days=lookback_days)).strftime("%Y-%m-%d")
        
        return self.get_market_data(symbols, start_date, end_date)


def check_qlib_data():
    """检查 Qlib 数据状态"""
    print("=" * 60)
    print("Qlib Data Check Report")
    print("=" * 60)
    
    # 配置
    config = QlibDataConfig(
        data_dir=Path("data/qlib_bin")
    )
    
    # 创建服务
    service = QlibDataService(config)
    
    # 获取股票列表
    print("\n📊 Stock Statistics:")
    all_stocks = service.reader.get_stock_list()
    cn_main = service.reader.get_stock_list("cn_main")
    indices = service.reader.get_stock_list("index")
    
    print(f"Total stocks: {len(all_stocks)}")
    print(f"A-share main board: {len(cn_main)}")
    print(f"Indices: {len(indices)}")
    
    # 示例：加载浦发银行数据
    print("\n📈 Sample Data (sh600000 - 浦发银行):")
    try:
        df = service.reader.load_stock_data(
            "sh600000",
            ["open", "high", "low", "close", "volume"],
            start_date="2024-01-01",
            end_date="2024-01-31"
        )
        print(df.head())
        print(f"\nData shape: {df.shape}")
        print(f"Date range: {df.index[0].date()} to {df.index[-1].date()}")
    except Exception as e:
        print(f"Error loading sample data: {e}")
    
    # 数据质量检查
    print("\n✅ Data Quality:")
    print(f"Market type: {service.config.market.upper()}")
    print(f"Frequency: {service.config.freq}")
    print(f"Calendar range: {service.reader.calendar[0].date()} to {service.reader.calendar[-1].date()}")
    
    return service


def create_mock_us_data():
    """
    创建模拟美股数据（基于A股数据）
    """
    print("\n" + "=" * 60)
    print("Creating Mock US Stock Data")
    print("=" * 60)
    
    # A股到美股的映射
    symbol_mapping = {
        "sh600000": "BAC",   # 浦发银行 -> 美国银行
        "sh600036": "CMB",   # 招商银行 -> 招商银行
        "sz000001": "PINS",  # 平安银行 -> Pinterest
        "sz000002": "VKE",   # 万科 -> Vanguard
        "sh600519": "BUD",   # 贵州茅台 -> 百威英博
        "sz000858": "LMT",   # 五粮液 -> 洛克希德马丁
        "sz002415": "GOOGL", # 海康威视 -> 谷歌
        "sh600276": "JNJ",   # 恒瑞医药 -> 强生
        "sz300750": "TSLA",  # 宁德时代 -> 特斯拉
        "sh600900": "AAPL",  # 长江电力 -> 苹果
    }
    
    print(f"Mapping {len(symbol_mapping)} stocks to US symbols...")
    
    # 这里只是演示，实际实现需要：
    # 1. 转换交易时间（A股 9:30-15:00 -> 美股 9:30-16:00 ET）
    # 2. 调整价格范围（人民币 -> 美元）
    # 3. 处理交易日历差异
    
    return symbol_mapping


if __name__ == "__main__":
    # 检查数据
    service = check_qlib_data()
    
    # 创建模拟美股数据映射
    mapping = create_mock_us_data()
    
    print("\n" + "=" * 60)
    print("Summary")
    print("=" * 60)
    print("✅ Qlib data is available (A-share market)")
    print("⚠️  This is Chinese A-share data, not US stock data")
    print("💡 Recommendation: Use mock data generator for US stocks")
    print("📝 Next steps:")
    print("   1. Create Mock Data Generator for US stocks")
    print("   2. Map A-share data to simulate US stocks")
    print("   3. Implement data replay service")