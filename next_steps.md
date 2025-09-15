# 下一步开发计划

## 🎯 立即开始：Mock Data Generator

### 创建模拟数据生成器

```bash
# 1. 创建目录结构
mkdir -p services/data_collectors/mock

# 2. 创建Mock Data Generator
# 文件：services/data_collectors/mock/mock_data_generator.py
```

### 核心功能设计

```python
class MockDataGenerator:
    """模拟数据生成器
    
    功能：
    1. 读取qlib_data_us_1d_latest中的日线数据
    2. 生成分钟线数据（插值）
    3. 发送到Kafka market.dev.v1
    4. 与Clock Service同步
    """
    
    def __init__(self):
        self.qlib_data_path = "data/qlib_data_us_1d_latest"
        self.kafka_producer = KafkaProducer(...)
        self.symbols = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "META", "NVDA"]
        
    def load_daily_data(self):
        """加载日线数据"""
        # 从qlib数据中读取
        # 选择最近的交易日数据
        
    def generate_minute_bars(self, daily_bar):
        """从日线生成分钟线"""
        # 简单策略：
        # 1. 开盘价 = 前日收盘价
        # 2. 收盘价 = 当日收盘价  
        # 3. 中间价格随机游走
        # 4. 成交量平均分布
        
    def stream_to_kafka(self):
        """发送到Kafka"""
        # Topic: market.dev.v1
        # 消息格式：Envelope + payload
        
    def sync_with_clock(self):
        """与Clock Service同步"""
        # 订阅clock.v1
        # 收到minute_close时发送数据
```

### 测试验证

```bash
# 1. 启动Clock Service
python scripts/start_services.py --env dev --services clock

# 2. 启动Mock Data Generator  
python services/data_collectors/mock/mock_data_generator.py

# 3. 验证Kafka消息
# 查看market.dev.v1 topic是否有数据

# 4. 验证ClickHouse存储
# 查看bars_1m_core表是否有数据写入
```

## 🚀 完整开发时间表

| 阶段 | 组件 | 时间 | 验证点 |
|-----|------|------|--------|
| Day 1 | Mock Data Generator | 1天 | Kafka有实时数据流 |
| Day 2 | 完善Qlib Offline | 1天 | 能训练出可用模型 |  
| Day 3-4 | Qlib Online Service | 2天 | 能生成交易信号 |
| Day 5-6 | Decision Engine | 2天 | 能生成订单 |
| Day 7 | Mock Execution | 1天 | 完整端到端流程 |

## 🎉 预期成果

完成后您将拥有：

1. **完整的数据流管道**: Mock Data → Kafka → ClickHouse → Qlib Online
2. **端到端交易流程**: 数据 → 特征 → 模型 → 信号 → 订单 → 成交
3. **可测试的系统**: 所有组件都能独立测试和集成测试
4. **符合架构设计**: 完全按照您的架构图实施

## 💡 关键成功因素

1. **数据质量**: Mock数据要足够真实，能触发有效信号
2. **时序同步**: 所有组件都要与Clock Service同步
3. **消息契约**: 严格按照Envelope格式通信
4. **渐进验证**: 每个组件都要单独测试通过再集成

**开始第一步：创建Mock Data Generator！** 🚀
