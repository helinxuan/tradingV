# 实施路线图 - 基于完整架构设计

## 🎯 核心思路
**数据采集层用模拟 → 走完整个 Qlib 流程 → 最后到模拟交易**

## 📊 当前状态对照架构图

### ✅ 已完成组件（对应架构图）

1. **事件总线（Kafka）**
   - ✅ Kafka Producer/Consumer 封装
   - ✅ Topics 创建（clock.v1, market.*.v1 等）
   - ✅ MessageEnvelope 契约标准

2. **Clock Service（权威时钟）**
   - ✅ minute_close 事件生成
   - ✅ watermark + grace_period 机制
   - ✅ 交易日历管理

3. **ClickHouse 真相库**
   - ✅ 表结构设计（_stg, _core 分层）
   - ✅ KafkaEngine → MV 直通链路
   - ✅ bars_1m, signals, orders, fills 表

4. **基础设施**
   - ✅ 环境隔离（dev/paper/live）
   - ✅ 配置管理系统
   - ✅ 健康检查系统

### 🚧 需要适配的组件

1. **数据采集层** ⚠️ 
   - 原设计：Tiger WebSocket/API
   - **现状：无权限**
   - **解决方案：Mock Data Generator**
     - 使用 A股数据模拟美股
     - 生成分钟级数据
     - 模拟实时数据流

### ❌ 待开发组件（按架构图顺序）

1. **Qlib Offline（研究与回测）** - 优先
2. **Qlib Online（在线推理）**
3. **Decision Engine（风控决策）**
4. **Execution Adapter（模拟执行）**

## 🗺️ 实施路线（按数据流顺序）

### Phase 1: 数据模拟层 ← **当前位置**
```
Mock Data Generator → Kafka(market.dev.v1) → ClickHouse
         ↑
    A股数据(qlib_bin)
```

**任务清单：**
- [ ] 创建 Mock Data Generator
  - [ ] A股到美股符号映射
  - [ ] 日线到分钟线插值
  - [ ] 实时数据流模拟
- [ ] 数据验证
  - [ ] 写入 Kafka
  - [ ] 存储到 ClickHouse
  - [ ] 数据质量检查

### Phase 2: Qlib Offline 离线训练
```
ClickHouse → Qlib Offline → 模型训练 → model_ver
```

**任务清单：**
- [ ] 完善 train.py
  - [ ] 从 ClickHouse 读取数据
  - [ ] 特征工程（Qlib 表达式）
  - [ ] 模型训练（LightGBM/XGBoost）
- [ ] 回测框架
  - [ ] 策略回测
  - [ ] 性能评估
  - [ ] 结果可视化
- [ ] 模型管理
  - [ ] 模型版本控制
  - [ ] MLflow/Recorder 集成

### Phase 3: Qlib Online 在线推理
```
Clock + Market Data → Qlib Online → signals.dev.v1.*
```

**任务清单：**
- [ ] 实现 QlibOnlineService
  - [ ] 订阅 clock.v1 + market.dev.v1
  - [ ] 加载离线训练的模型
  - [ ] 实时特征计算
  - [ ] 信号生成
- [ ] 多模型融合
- [ ] 阈值过滤/冷却期

### Phase 4: Decision Engine 风控决策
```
signals.dev.v1.* → Decision Engine → orders.unified.dev.v1.core
```

**任务清单：**
- [ ] 信号到订单转换
- [ ] 预交易风控
  - [ ] 仓位限制
  - [ ] 回撤控制
  - [ ] 速率限制
- [ ] 订单生成

### Phase 5: 模拟执行层
```
orders.unified.dev.v1.core → Mock Adapter → fills.dev.v1.core
```

**任务清单：**
- [ ] Mock Trading Adapter
  - [ ] 模拟订单执行
  - [ ] 成交回报生成
  - [ ] 滑点模拟
- [ ] 账户状态管理
- [ ] PnL 计算

### Phase 6: 监控与优化
```
Metrics → Prometheus → Grafana
```

**任务清单：**
- [ ] 端到端延迟监控
- [ ] 数据质量监控
- [ ] 策略性能监控
- [ ] Kill Switch 实现

## 📝 关键决策点

### 1. 数据源策略
**决定：使用 Mock Data Generator**
- ✅ 优点：可立即开始，不依赖外部权限
- ✅ 保留 Tiger Collector 接口，未来可切换
- ⚠️ 注意：需要做好数据映射和转换

### 2. 开发优先级
**决定：按数据流顺序开发**
1. Mock Data → 2. Qlib Offline → 3. Qlib Online → 4. Decision → 5. Execution

### 3. 环境策略
**决定：全程使用 dev 环境**
- 所有 topics 使用 `.dev.` 命名空间
- is_replay 标记区分回放和实时
- 执行层只做模拟，不接实盘

## 🚀 下一步行动（本周目标）

### Day 1-2: Mock Data Generator
```python
# 核心功能
class MockDataGenerator:
    def __init__(self):
        self.qlib_service = QlibDataService()
        self.symbol_mapping = {...}  # A股→美股
    
    def generate_minute_bars(self):
        # 从日线生成分钟线
        pass
    
    def stream_to_kafka(self):
        # 模拟实时数据流
        pass
```

### Day 3-4: Qlib Offline 完善
```python
# 训练流程
def train_model():
    # 1. 从 ClickHouse 加载数据
    data = load_from_clickhouse()
    
    # 2. 特征工程
    features = calculate_features(data)
    
    # 3. 训练模型
    model = train_lgb(features)
    
    # 4. 保存模型
    save_model(model, version="v1.0.0")
```

### Day 5: 集成测试
- 端到端数据流测试
- 性能基准测试
- 文档更新

## 🎊 预期成果

完成后，我们将拥有：
1. **完整的数据流管道**：Mock Data → Kafka → ClickHouse
2. **可工作的 Qlib 离线训练**：能产出可用模型
3. **端到端流程验证**：从数据到信号的完整链路
4. **可扩展的架构**：随时可接入真实数据源

## 风险与缓解

| 风险 | 影响 | 缓解措施 |
|-----|------|---------|
| A股数据与美股差异大 | 策略效果偏差 | 做好映射关系，关注共性规律 |
| 分钟数据插值不准确 | 回测结果失真 | 使用合理的插值算法，标注模拟数据 |
| 模型过拟合 | 实盘效果差 | 严格的交叉验证，保守的参数 |

## 总结

**核心路径：Mock Data → Qlib Offline → Qlib Online → Decision → Mock Execution**

这条路径完全符合架构设计，只是在数据源上做了临时替代。系统架构保持不变，未来接入 Tiger API 时只需要替换 Mock Data Generator 即可。