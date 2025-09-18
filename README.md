# 美股分钟级实盘交易系统

基于 Kafka + Qlib + ClickHouse 的高性能美股分钟级自动化交易系统。

## 🚀 快速开始

### 环境要求
- Python 3.9.10 (推荐使用虚拟环境)
- Kafka 3.6+ (KRaft 模式)
- ClickHouse 23.8+
- Tiger Trade API 账户

### 安装依赖

**推荐使用虚拟环境安装：**
```bash
# 创建虚拟环境（确保使用 Python 3.9.10）
python -m venv venv

# 激活虚拟环境
# Windows:
venv\Scripts\activate
# Linux/macOS:
source venv/bin/activate

# 安装依赖
pip install -r requirements.txt

# 或者使用开发模式安装（推荐）
pip install -e .
```

### 初始化系统
```bash
python init.py --env dev
```

### 启动服务
```bash
# 1. 启动所有服务（自动按依赖顺序）
python scripts/start_services.py --env dev

# 2. 查看服务状态
python scripts/start_services.py --action status

# 3. 查看服务日志
python scripts/start_services.py --action logs --service clock

# 4. 重启特定服务
python scripts/start_services.py --action restart --service tiger_collector

# 5. 停止所有服务
python scripts/start_services.py --action stop
```

## 📊 系统架构

```
数据采集层 (Tiger API) → Kafka 事件总线 → 在线推理 (Qlib)
                ↓                              ↓
        ClickHouse 存储              风控决策 → 订单执行
```

详细架构请参考 [系统架构与实施状态](docs/SYSTEM_STATUS.md)

## 🏗️ 项目结构

```
tradingV/
├── services/           # 核心服务
│   ├── clock/         # 权威时钟服务
│   ├── data_collectors/   # 数据采集 (mock/tiger)
│   ├── qlib_online/   # Qlib在线推理服务 (Alpha158)
│   ├── decision/      # 风控决策引擎
│   └── execution/     # 订单执行服务
├── infrastructure/    # 基础设施
│   ├── kafka/        # 消息总线组件
│   └── clickhouse/   # 时序数据存储
├── research/         # 研究和训练
│   └── offline/      # 离线模型训练 (Qlib Alpha158)
├── features/         # 特征工程 (Alpha158标准)
├── configs/          # 配置管理
├── scripts/          # 运维脚本
└── docs/            # 文档说明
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
- ⚠️ 自动重连（待实现）
- 对账机制

## 📋 配置说明

### 环境配置
```yaml
# configs/env.yaml
environments:
  dev:
    kafka_bootstrap: "localhost:9092"
    clickhouse: "localhost:8124"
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
# 系统健康检查
python scripts/health_check.py

# 持续监控（每5秒检查一次）
python scripts/health_check.py --watch 5

# 导出健康报告
python scripts/health_check.py --export

# 紧急停止开关 (Kill Switch)
python scripts/kill_switch.py --action emergency     # 紧急模式：禁用交易+撤单+平仓
python scripts/kill_switch.py --action flatten_all   # 平仓所有持仓
python scripts/kill_switch.py --action cancel_all    # 取消所有订单
python scripts/kill_switch.py --action disable_trading  # 禁用交易
python scripts/kill_switch.py --action status        # 查看系统状态
python scripts/kill_switch.py --action history       # 查看操作历史

# live 环境需要确认
python scripts/kill_switch.py --action emergency --env live --confirm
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

## 📊 开发进度

### ✅ 已完成 (2025-01-13)
- [x] 项目初始化脚本 (init.py)
- [x] Kafka topics 创建
- [x] ClickHouse 数据库和表结构
- [x] 环境配置管理 (.env)
- [x] 项目文档框架
- [x] 服务启动脚本 (start_services.py)
  - 支持服务依赖检查和按顺序启动
  - 自动监控和崩溃重启
  - 日志管理和状态查看
  - 优雅关闭处理
- [x] 健康检查脚本 (health_check.py)
  - 基础设施健康检查（Kafka、ClickHouse、网络）
  - 服务状态监控
  - 数据流验证
  - 系统资源监控
  - JSON 报告导出
  - 持续监控模式
- [x] Clock Service 核心功能 - **完成**
  - 分钟级时钟事件生成
  - 水印机制（45秒延迟）
  - 优雅期处理（15秒）
  - 完整交易日历（含美股节假日）
  - 市场状态跟踪（pre_market/open/after_market/closed）
  - 健康检查端点（http://localhost:8001/health）
  - 监控指标端点（http://localhost:8001/metrics）
  - 状态查询端点（http://localhost:8001/status）
  - 订阅管理功能
  - 错误重试和恢复机制

### 🚧 进行中
- [ ] Qlib 离线数据集成 - **优先**
- [ ] 模拟数据生成器 (Mock Data Generator)

### 📋 待开发（优先级已调整）
#### 阶段一：运维工具链
- [x] 紧急停止脚本 (kill_switch.py) - **完成**

#### 阶段二：数据和回测系统（当前重点）
- [ ] Qlib Offline 训练系统完善
- [ ] 数据回放服务 (Data Replay Service)
- [ ] 回测引擎 (Backtest Engine)
- [ ] 特征工程框架

#### 阶段三：模拟交易系统
- [ ] Qlib Online 在线推理
- [x] Decision Engine 风控决策 - **完成**
- [x] 模拟交易适配器 - **完成**

#### 阶段四：实盘准备（待 Tiger API 权限）
- [ ] Tiger Collector 数据采集
- [x] Tiger Adapter 订单执行 - **完成**（模拟+实盘架构）
- [x] 实盘风控系统 - **完成**

#### 阶段五：监控与优化
- [ ] Prometheus 监控指标
- [ ] 性能优化
- [ ] 自动化测试套件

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
  - live 环境操作需要白名单授权
  - 支持单独撤单/平仓或完整紧急停止
  - 所有操作都有详细日志记录

## 📚 文档链接

- [系统架构与实施状态](docs/SYSTEM_STATUS.md) ⭐ **核心文档**
- [完整运行指南](运行指南.md)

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