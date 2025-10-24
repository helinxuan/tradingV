# 美股分钟级实盘交易系统

基于 Kafka + Qlib + ClickHouse 的高性能美股分钟级自动化交易系统。

## 🚀 快速开始

### 环境要求
- Python 3.9+ (推荐使用虚拟环境)
- Kafka 3.6+ (KRaft 模式)
- ClickHouse 23.8+
- Tiger Trade API 账户

### 安装依赖

**推荐使用虚拟环境安装：**
```bash
# 创建虚拟环境（确保使用 Python 3.9+）
python -m venv venv

# 激活虚拟环境
# Windows:
venv\Scripts\activate
# Linux/macOS:
source venv/bin/activate

# 安装依赖
pip install -r requirements.txt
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
python scripts/start_services.py --action restart --service mock_data

# 5. 停止所有服务
python scripts/start_services.py --action stop
```

提示：服务ID包括 `clock`、`mock_data`、`qlib_online`、`decision_engine`、`tiger_adapter`、`quant_trading_metrics`。默认使用 `mock_data` 作为行情数据源，若需对接 Tiger 实盘请启用 `tiger_collector` 并准备好凭证。

日志查看：上述 logs 子命令在 Linux/macOS 下依赖 tail。Windows 用户可直接打开 `logs/` 目录下对应服务的最新日志文件，或使用 PowerShell：

```powershell
Get-Content .\logs\clock_*.log -Wait
```

### 监控与可观测性

```bash
# 启动 Prometheus + Grafana 监控栈
docker compose -f infrastructure/monitoring/docker-compose.yml up -d

# 启动交易系统（包含业务监控服务）
python scripts/start_services.py --env dev
```

**监控架构**：
- **基础设施监控**: Prometheus + Grafana + Docker Compose 自动部署
- **业务监控服务**: 专业量化交易指标收集和分析
- **可观测性框架**: 统一的日志、指标、链路追踪

**监控服务访问**：
- **Prometheus**: http://localhost:9091 - 指标收集与存储（注意端口9091）
- **Grafana**: http://localhost:3000 - 可视化仪表板（默认账号 `admin/admin`）
- **业务监控服务**: http://localhost:9007/metrics - 量化交易业务指标

**监控端点分布**：
- **系统指标**：各服务 HTTP 端口 + 1000（clock → `9001`、mock → `9002`、qlib → `9003`、decision → `9004`、tiger → `9005`、persistence → `9006`）
- **业务指标**：`quant_trading_metrics` → `9007`

**完整监控功能**：

1. **系统级监控**
   - 服务健康状态检查（每10秒自动检测）
   - Kafka消费者延迟和吞吐量
   - 端到端消息延迟（SLO：< 5秒）
   - 服务运行时间和错误率

2. **业务级监控**
   - **信号监控**：信号生成数量、质量分布、模型置信度
   - **订单监控**：订单下单成功率、执行延迟、状态分布
   - **成交监控**：成交率、价格滑点、执行质量
   - **风险监控**：风控拦截率、仓位监控、实时P&L
   - **转换率分析**：信号→订单、订单→成交转换效率

3. **可观测性框架**
   - **分布式追踪**：OpenTelemetry 实现，trace_id 贯穿全链路
   - **结构化日志**：统一格式，汇总到 `logs/centralized.log`
   - **SLO监控**：延迟、错误率、消费者延迟等关键指标阈值告警

4. **数据持久化**
   - **实时流处理**：Kafka 消息实时监控
   - **历史数据回填**：ClickHouse 持久化数据定期同步
   - **指标缓存**：内存缓冲区优化性能

**Grafana 仪表板**：
- **量化交易监控面板**：50+ 专业业务指标，包含信号质量、执行效率、风险状况
- **系统可观测性面板**：服务健康、性能指标、链路追踪可视化

**监控配置特性**：
- **中文本地化**：Grafana 界面支持中文
- **高频采集**：1秒采集间隔，支持高频交易监控
- **数据保留**：Prometheus 7天数据保留，支持历史分析
- **自动发现**：Docker 网络自动服务发现

> 若在 Linux 环境中无法访问 `host.docker.internal`，请将 `infrastructure/monitoring/prometheus.yml` 中的目标地址替换为宿主机实际 IP。

## 📊 系统架构

```
数据采集层 (Tiger API) → Kafka 事件总线 → 在线推理 (Qlib)
                ↓                              ↓
        ClickHouse 存储              风控决策 → 订单执行

                 ↓
         Realtime Aggregator → Redis 热缓存 → React GUI
                           ↘︎  ClickHouse 预聚合

```

### ♻️ Realtime Aggregator（新增缓存层）

- **Kafka 多源消费**：统一消费 `market`/`signals`/`orders`/`fills` topic，按事件类型分流。
- **Redis 热状态**：维护 `positions`、`last_price`、`pnl_rt`、`pending` 等 Hash/Value，GUI <300ms 获取。
- **WebSocket 推送**：内置 SSE/WebSocket 通道，事件触发即刻向 React 面板广播增量数据。
- **ClickHouse 批量写**：将实时明细与分钟聚合缓冲，按 1s 窗口批量写入 `realtime_*` 系列表。
- **轻量告警**：内置窗口化 PnL 监控，支持 Lark/企微 webhook 告警，默认 60s/300s 冷却。
- **部署集成**：通过 `scripts/start_services.py` 统一调度，默认端口 `8008`（健康）/`9010`（Prometheus）。

详细架构请参考 [系统架构与实施状态](docs/SYSTEM_STATUS.md)

## 🏗️ 项目结构

```
tradingV/
├── configs/              # 环境与连接配置（.env、dev.yaml 等）
├── services/             # 业务服务（可独立运行）
│   ├── clock/            # 权威时钟（系统节拍）
│   ├── common/           # 通用服务组件
│   ├── data/             # 数据服务
│   ├── data_collectors/  # 行情采集：mock / tiger
│   ├── features/         # 在线特征计算
│   ├── decision/         # 风控与下单决策
│   ├── execution/        # 券商适配（tiger / ib）
│   ├── monitoring/       # 业务监控服务
│   └── qlib_online/      # 在线推理（Alpha158）
├── infrastructure/       # 基础设施接入
│   ├── kafka/            # 生产/消费封装
│   ├── clickhouse/       # DDL、客户端及文档
│   └── monitoring/       # 监控基础设施（Prometheus/Grafana）
├── research/             # 研究与训练（离线）
│   └── offline/          # 训练脚本与工作流
├── features/             # 表达式库（Alpha158）
├── monitoring/           # 可观测性模块（OTel/日志）
├── scripts/              # 运维脚本（启动/健康/熔断）
├── models/               # 模型仓库（版本化）
├── data/                 # 数据输出/缓存
├── logs/                 # 服务日志
├── docs/                 # 文档（总览/状态）
├── init.py               # 一键初始化
├── requirements.txt      # 依赖清单
└── 使用指南.md           # 使用指南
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

### Quant Trading Metrics Service
量化交易业务监控：
- 信号生成监控（信号数量、质量、延迟）
- 订单执行监控（下单成功率、执行延迟、成交率）
- 风险监控（风控拦截、仓位监控、实时P&L）
- 转换率分析（信号→订单、订单→成交）
- 系统健康监控（服务状态、资源使用、错误率）

## 📋 配置说明

本项目采用 `.env` + `configs/{env}.yaml` 组合配置：

- `.env`：由 `python init.py --env dev` 生成，包含运行环境与基础设施连接信息，例如：

```bash
TRADING_ENV=dev
TRADING_KAFKA_BOOTSTRAP_SERVERS=192.168.0.3:9094
TRADING_KAFKA_GROUP_ID_PREFIX=trading
TRADING_CLICKHOUSE_HOST=192.168.0.3
TRADING_CLICKHOUSE_HTTP_PORT=8124
TRADING_CLICKHOUSE_DATABASE=trading
TRADING_CLICKHOUSE_USER=default
TRADING_CLICKHOUSE_PASSWORD=123456
# Tiger API（需要自行填充）
TRADING_TIGER_APP_KEY=
TRADING_TIGER_APP_SECRET=
TRADING_TIGER_PRIVATE_KEY_PATH=
TRADING_TIGER_ACCOUNT=
TRADING_TIGER_SANDBOX=true
```

- `configs/dev.yaml`、`configs/paper.yaml`、`configs/live.yaml`：由初始化脚本创建/维护，包含 Kafka、ClickHouse 与服务开关/端口等更详细配置，示例（节选）：

```yaml
env: dev
kafka:
  bootstrap_servers: 192.168.0.3:9094
  group_id_prefix: trading
clickhouse:
  host: 192.168.0.3
  port: 9000
  database: trading
  user: default
  password: 123456
services:
  clock: { enabled: true, port: 8001 }
  tiger_collector: { enabled: false, port: 8002 }
  qlib_online: { enabled: true, port: 8003 }
  decision_engine: { enabled: true, port: 8004 }
  tiger_adapter: { enabled: true, port: 8005 }
```

## 🔧 运维管理

### 服务启动顺序
1. Kafka + ClickHouse
2. Clock Service
3. Quant Trading Metrics Service（业务监控）
4. Mock Data Generator（或 Tiger Collector）
5. Qlib Online
6. Decision Engine
7. Tiger Adapter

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

# paper/live 环境建议加确认
python scripts/kill_switch.py --action emergency --env live --confirm
```

## 📈 回测研究

### 训练与导出（Qlib Offline）
```bash
python research/offline/train_and_export.py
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
- [x] Prometheus 监控指标 - **完成**
- [x] Grafana 可视化仪表板 - **完成**
- [x] 业务监控服务 (Quant Trading Metrics) - **完成**
- [x] OpenTelemetry 分布式追踪 - **完成**
- [x] 结构化日志集中 - **完成**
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
- [监控系统使用指南](docs/MONITORING_GUIDE.md) 📊 **监控专题**
- [订单状态管理](docs/ORDER_STATE_MANAGEMENT.md) 📋 **订单管理**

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