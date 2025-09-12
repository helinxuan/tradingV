# 美股分钟级实盘交易系统

基于 Kafka + Qlib + ClickHouse 的高性能美股分钟级自动化交易系统。

## 🚀 快速开始

### 环境要求
- Python 3.10+
- Kafka 3.6+ (KRaft 模式)
- ClickHouse 23.8+
- Tiger Trade API 账户

### 安装依赖
```bash
pip install -r requirements.txt
```

### 初始化系统
```bash
python init.py --env dev
```

### 启动服务
```bash
# 1. 启动基础设施
python scripts/start_infra.py

# 2. 启动核心服务
python scripts/start_services.py --env dev
```

## 📊 系统架构

```
数据采集层 (Tiger API) → Kafka 事件总线 → 在线推理 (Qlib)
                ↓                              ↓
        ClickHouse 存储              风控决策 → 订单执行
```

详细架构请参考 [技术架构文档](docs/ARCHITECTURE.md)

## 🏗️ 项目结构

```
tradingV/
├── services/           # 核心服务
│   ├── clock/         # 权威时钟服务
│   ├── data_collectors/   # 数据采集
│   ├── qlib_online/   # 在线推理
│   ├── decision/      # 风控决策
│   └── execution/     # 订单执行
├── infrastructure/    # 基础设施
│   ├── kafka/        # 消息总线
│   └── clickhouse/   # 时序存储
├── research/         # 研究回测
├── configs/          # 配置管理
└── scripts/          # 运维脚本
```

## 🛠️ 核心组件

### Clock Service
统一时钟服务，协调系统时序动作：
- 分钟级 minute_close 事件
- 水印机制保证数据完整性
- 优雅期处理网络延迟

### Tiger Collector
实时行情数据采集：
- WebSocket 1分钟聚合行情
- 处理停牌、拆股等企业行动
- 交易日历对齐

### Qlib Online
机器学习在线推理：
- 动态加载模型版本
- 多模型融合
- 实时特征计算

### Decision Engine
风控决策引擎：
- 预交易风控检查
- 仓位和风险管理
- 订单生成和路由

### Tiger Adapter
券商接口适配：
- 订单执行和管理
- 幂等性保证
- 自动重连和对账

## 📋 配置说明

### 环境配置
```yaml
# configs/env.yaml
environments:
  dev:
    kafka_bootstrap: "localhost:9092"
    clickhouse: "localhost:8123"
    tiger_api: "sandbox"
  
  paper:
    kafka_bootstrap: "kafka-paper:9092"
    clickhouse: "ch-paper:8123"
    tiger_api: "paper"
  
  live:
    kafka_bootstrap: "kafka-prod:9092"
    clickhouse: "ch-prod:8123"
    tiger_api: "prod"
```

### 策略配置
```yaml
# configs/strategy.yaml
strategies:
  momentum:
    enabled: true
    model_version: "v1.2.0"
    max_position: 0.2
    stop_loss: 0.05
```

## 🔧 运维管理

### 服务启动顺序
1. Kafka + ClickHouse
2. Clock Service
3. Tiger Collector
4. Qlib Online
5. Decision Engine
6. Tiger Adapter

### 监控指标
- 端到端延迟 < 1s (P95)
- 数据完整性 > 99.99%
- 系统可用性 > 99.9%

### 紧急操作
```bash
# 停止所有交易
python scripts/kill_switch.py --action flatten_all

# 取消所有订单
python scripts/kill_switch.py --action cancel_all

# 系统健康检查
python scripts/health_check.py
```

## 📈 回测研究

### 数据准备
```python
from research.data_loader import load_bars
df = load_bars(symbols=['AAPL', 'GOOGL'], 
               start='2024-01-01', 
               end='2024-01-31')
```

### 模型训练
```python
from research.qlib_offline import train_model
model = train_model(
    data=df,
    features=feature_config,
    label='return_1d'
)
```

### 策略回测
```python
from research.backtest import run_backtest
results = run_backtest(
    model=model,
    data=df,
    config=backtest_config
)
```

## 🚦 部署流程

### 1. 开发环境 (dev)
- 本地开发和调试
- 单元测试和集成测试

### 2. 模拟盘 (paper)
- 实时数据，模拟交易
- 策略验证和调优

### 3. 实盘 (live)
- 小资金测试
- 逐步放大规模
- 严格风控监管

## ⚠️ 风险提示

- **环境隔离**: 严格区分 dev/paper/live
- **权限管理**: 实盘需要白名单授权
- **风控限制**: 强制仓位和频率限制
- **紧急熔断**: Kill Switch 一键停止

## 📚 文档链接

- [技术架构](docs/ARCHITECTURE.md)
- [API 文档](docs/API.md)
- [部署指南](docs/DEPLOYMENT.md)
- [运维手册](docs/OPERATIONS.md)

## 🤝 贡献指南

1. Fork 项目
2. 创建特性分支
3. 提交变更
4. 推送到分支
5. 创建 Pull Request

## 📄 许可证

MIT License

## 🆘 支持

- Issue: GitHub Issues
- Email: support@example.com
- Wiki: 内部 Wiki