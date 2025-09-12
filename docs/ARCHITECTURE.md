# 美股分钟级实盘交易系统 - 技术架构文档

## 1. 系统概述

本系统是一个基于 Kafka + Qlib + ClickHouse 的美股分钟级实盘交易系统，采用事件驱动架构，支持实时数据采集、特征工程、机器学习推理、风控决策和订单执行的全流程自动化交易。

### 1.1 核心特性
- **高性能事件驱动**: 基于 Kafka KRaft 模式的事件总线，毫秒级延迟
- **实时机器学习**: Qlib 在线推理，支持多模型融合和动态加载
- **时序数据存储**: ClickHouse 作为真相库，支持高效时序查询和回放
- **风控体系完备**: 预交易风控、仓位管理、止损控制、紧急熔断
- **可观测性强**: 端到端追踪、结构化日志、实时监控指标

### 1.2 设计原则
- **必需优先**: 先实现核心功能，预留接口供后续扩展
- **契约驱动**: 所有服务通过 Kafka 消息契约通信
- **幂等设计**: 支持重试和故障恢复，避免重复下单
- **环境隔离**: dev/paper/live 环境严格隔离，防止误操作

## 2. 系统架构

### 2.1 分层架构

```
┌─────────────────────────────────────────────────────┐
│             表示层 (Presentation)                    │
│         监控面板 / 运维控制台 / API Gateway          │
└─────────────────────────────────────────────────────┘
                          │
┌─────────────────────────────────────────────────────┐
│            应用服务层 (Application Services)         │
│   ┌─────────────────────────────────────────────┐   │
│   │ Clock │ Tiger │ Qlib  │ Decision │ Tiger   │   │
│   │ Svc   │ Collector │ Online │ Engine │ Adapter │   │
│   └─────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────┘
                          │
┌─────────────────────────────────────────────────────┐
│           事件总线层 (Event Bus - Kafka)             │
│    Topics: clock.v1, market.live.v1, signals.v1     │
│           orders.v1, fills.v1, admin.v1             │
└─────────────────────────────────────────────────────┘
                          │
┌─────────────────────────────────────────────────────┐
│           数据存储层 (Data Storage)                  │
│         ClickHouse (时序数据) + S3 (冷存储)          │
└─────────────────────────────────────────────────────┘
```

### 2.2 核心组件说明

#### 2.2.1 Clock Service (权威时钟服务)
- **职责**: 生成全局统一的时间信号，协调各服务的时序动作
- **功能**:
  - 分钟级别的 `minute_close` 事件，触发特征计算和信号生成
  - 水印机制 (watermark) 确保数据完整性
  - 优雅期 (grace_period) 处理网络延迟
- **输出**: `clock.v1` topic

#### 2.2.2 Tiger Collector (数据采集器)
- **职责**: 从 Tiger API 采集实时行情数据
- **功能**:
  - WebSocket 订阅 1 分钟聚合行情
  - 处理停牌、拆股、并购等企业行动
  - 日历对齐，确保交易日准确性
- **输出**: `market.live.v1` topic

#### 2.2.3 Qlib Online (在线推理服务)
- **职责**: 实时特征计算和模型推理
- **功能**:
  - 加载离线训练的模型 (model_ver)
  - 多模型融合和阈值过滤
  - 冷却期和黑名单管理
- **输入**: `clock.v1`, `market.live.v1`
- **输出**: `signals.live.v1.{strategy}` topic

#### 2.2.4 Decision Engine (风控决策引擎)
- **职责**: 信号转换为可执行订单，执行预交易风控
- **功能**:
  - 信号到目标仓位的转换
  - 仓位限制、回撤控制、速率限制
  - 借券可用性检查
- **输入**: `signals.live.v1.*`
- **输出**: `orders.unified.live.v1.core` topic

#### 2.2.5 Tiger Adapter (执行适配器)
- **职责**: 与 Tiger 券商接口对接，执行订单
- **功能**:
  - 订单下单、撤单、状态跟踪
  - client_oid 幂等性保证
  - 自动重连和对账
- **输入**: `orders.unified.live.v1.core`
- **输出**: `fills.live.v1.core` topic

### 2.3 数据流设计

#### 2.3.1 实时交易流程
```
行情数据 → Tiger Collector → Kafka(market.v1)
    ↓
Clock Service → Kafka(clock.v1) → Qlib Online
    ↓
特征计算 → 模型推理 → Kafka(signals.v1)
    ↓
Decision Engine → 风控检查 → Kafka(orders.v1)
    ↓
Tiger Adapter → 订单执行 → Kafka(fills.v1)
    ↓
ClickHouse 持久化
```

#### 2.3.2 回测流程
```
ClickHouse 历史数据 → Qlib Offline
    ↓
特征工程 → 模型训练 → 回测评估
    ↓
模型注册 (MLflow/Recorder)
    ↓
部署到 Qlib Online
```

## 3. 消息契约规范

### 3.1 Envelope 标准格式
所有 Kafka 消息都必须包含以下 Envelope 字段：

```python
@dataclass
class Envelope:
    schema_ver: str           # 消息版本，如 "1.0.0"
    trace_id: str            # 全链路追踪 ID
    env: str                 # 环境: dev/paper/live
    is_replay: bool          # 是否为回放数据
    source: str              # 来源服务名
    event_time: datetime     # 事件时间 (UTC)
    ingest_time: datetime    # 摄入时间
    payload: dict           # 实际业务数据
```

### 3.2 Topic 命名规范
- 格式: `{domain}.{env}.v{version}.{subtype}`
- 示例: `market.live.v1`, `signals.live.v1.momentum`

### 3.3 关键消息示例

#### Clock Event
```json
{
    "schema_ver": "1.0.0",
    "trace_id": "550e8400-e29b-41d4-a716-446655440000",
    "env": "live",
    "event_time": "2024-01-15T15:31:00Z",
    "payload": {
        "minute": "2024-01-15T15:31:00Z",
        "watermark": "2024-01-15T15:30:45Z",
        "market_status": "open"
    }
}
```

#### Market Data
```json
{
    "schema_ver": "1.0.0",
    "env": "live",
    "payload": {
        "symbol": "AAPL",
        "timestamp": "2024-01-15T15:31:00Z",
        "open": 185.20,
        "high": 185.50,
        "low": 185.10,
        "close": 185.35,
        "volume": 125000,
        "vwap": 185.32
    }
}
```

## 4. ClickHouse 表结构设计

### 4.1 分层存储架构
- **_stg 层**: KafkaEngine 原始摄入，不做任何处理
- **_core 层**: 物化视图清洗去重，标准化存储
- **_agg 层**: 预聚合加速查询

### 4.2 核心表结构

#### bars_1m (分钟K线表)
```sql
CREATE TABLE market.bars_1m_core (
    symbol String,
    timestamp DateTime64(3, 'UTC'),
    open Decimal(10, 2),
    high Decimal(10, 2),
    low Decimal(10, 2),
    close Decimal(10, 2),
    volume UInt64,
    vwap Decimal(10, 2),
    trades_count UInt32,
    env String,
    ingest_time DateTime64(3)
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp)
TTL timestamp + INTERVAL 90 DAY;
```

#### signals (信号表)
```sql
CREATE TABLE trading.signals_core (
    strategy String,
    symbol String,
    timestamp DateTime64(3, 'UTC'),
    signal_type String,  -- 'long', 'short', 'close'
    signal_strength Decimal(5, 4),
    target_position Decimal(5, 4),
    model_version String,
    features Map(String, Float64),
    trace_id String,
    env String
) ENGINE = ReplacingMergeTree()
PARTITION BY (toYYYYMM(timestamp), strategy)
ORDER BY (symbol, timestamp, strategy);
```

## 5. 部署架构

### 5.1 环境配置
```yaml
environments:
  dev:
    kafka_bootstrap: "localhost:9092"
    clickhouse: "localhost:8123"
    tiger_api: "sandbox-api"
    
  paper:
    kafka_bootstrap: "kafka-paper:9092"
    clickhouse: "clickhouse-paper:8123"
    tiger_api: "paper-api"
    
  live:
    kafka_bootstrap: "kafka-prod:9092"
    clickhouse: "clickhouse-prod:8123"
    tiger_api: "prod-api"
    whitelist: ["authorized_strategies"]
```

### 5.2 服务依赖关系
```mermaid
graph TD
    Clock[Clock Service]
    Tiger[Tiger Collector]
    Qlib[Qlib Online]
    Decision[Decision Engine]
    Adapter[Tiger Adapter]
    
    Kafka[Kafka Cluster]
    CH[ClickHouse]
    
    Clock --> Kafka
    Tiger --> Kafka
    Kafka --> Qlib
    Qlib --> Kafka
    Kafka --> Decision
    Decision --> Kafka
    Kafka --> Adapter
    Adapter --> Kafka
    Kafka --> CH
```

## 6. 性能指标

### 6.1 延迟要求
- 行情数据到信号生成: < 500ms (P95)
- 信号到订单执行: < 200ms (P95)
- 端到端延迟: < 1s (P95)

### 6.2 吞吐量
- 行情处理: 10,000 symbols/秒
- 信号生成: 1,000 signals/秒
- 订单处理: 100 orders/秒

### 6.3 可用性
- 系统可用性: 99.9%
- 数据完整性: 99.99%
- 故障恢复时间: < 1 分钟

## 7. 安全机制

### 7.1 访问控制
- 环境隔离: dev/paper/live 严格隔离
- 策略白名单: live 环境需要明确授权
- API 密钥管理: 使用 Vault 或 KMS

### 7.2 风控措施
- Kill Switch: 紧急停止所有交易
- Position Limits: 单股和总仓位限制
- Rate Limiting: 订单频率限制
- Circuit Breaker: 异常检测自动熔断

### 7.3 审计日志
- 所有订单和交易记录
- 风控决策日志
- 系统操作审计

## 8. 监控告警

### 8.1 关键指标
- **延迟监控**: 各阶段处理延迟
- **数据质量**: 缺失率、异常值
- **交易指标**: 成交率、滑点、PnL
- **系统健康**: CPU、内存、网络、磁盘

### 8.2 告警规则
- 延迟超过阈值
- 数据缺失或延迟
- 异常交易模式
- 系统资源告警

## 9. 扩展性设计

### 9.1 已预留接口
- 多券商适配器接口
- Schema Registry 集成点
- 特征工程服务分离
- 回放系统接入点

### 9.2 未来扩展方向
- 支持期权等衍生品
- 接入更多数据源（新闻、财报）
- 分布式回测系统
- 多策略并行运行

## 10. 项目目录结构

```
tradingV/
├── services/                 # 核心服务
│   ├── clock/               # 时钟服务
│   ├── data_collectors/     # 数据采集器
│   │   └── tiger/          # Tiger API 采集器
│   ├── feature_engine/      # 特征工程服务（预留）
│   ├── qlib_online/        # Qlib 在线推理
│   ├── decision/           # 风控决策引擎
│   └── execution/          # 执行层
│       └── tiger_adapter/  # Tiger 适配器
├── infrastructure/          # 基础设施
│   ├── kafka/              # Kafka 配置和工具
│   └── clickhouse/         # ClickHouse DDL
├── research/               # 研究回测
│   └── qlib_offline/      # Qlib 离线训练
├── configs/               # 配置文件
├── scripts/              # 运维脚本
├── tests/               # 测试代码
└── docs/               # 文档
```

## 11. 开发规范

### 11.1 代码规范
- Python 3.10+
- 类型注解 (typing)
- 异步优先 (asyncio)
- 结构化日志 (structlog)

### 11.2 测试要求
- 单元测试覆盖率 > 80%
- 集成测试覆盖核心流程
- 性能测试验证延迟指标

### 11.3 部署流程
1. 本地开发 (dev)
2. 集成测试 (dev)
3. 模拟盘验证 (paper)
4. 小资金实盘 (live with limits)
5. 正式上线 (live)

## 12. 运维手册

### 12.1 启动顺序
1. Kafka + ClickHouse
2. Clock Service
3. Tiger Collector
4. Qlib Online
5. Decision Engine
6. Tiger Adapter

### 12.2 故障处理
- 服务重启自动恢复
- 消息重放机制
- 手动对账工具
- 紧急停止开关

### 12.3 日常维护
- 日志轮转和清理
- 性能指标监控
- 模型版本管理
- 数据备份和归档