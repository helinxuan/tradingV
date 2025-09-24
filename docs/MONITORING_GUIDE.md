# 量化交易系统监控指南

本指南详细介绍量化交易系统的完整监控架构、使用方法和最佳实践。

## 🏗️ 监控架构概览

```text
┌─────────────────────── 监控数据流 ───────────────────────┐
│                                                       │
│  交易服务 → Prometheus 指标 → Grafana 可视化           │
│      ↓                                                │
│  结构化日志 → centralized.log                         │
│      ↓                                                │
│  OpenTelemetry → 分布式追踪                           │
│                                                       │
└───────────────────────────────────────────────────────┘
```

### 核心组件

- **监控基础设施**: Prometheus + Grafana + Docker 自动化部署
- **业务监控服务**: 专业量化交易指标收集和分析
- **可观测性框架**: 统一的日志、指标、链路追踪
- **告警系统**: SLO 阈值监控和告警

## 🚀 快速开始

### 1. 启动监控基础设施

```bash
# 启动 Prometheus + Grafana 监控栈
cd infrastructure/monitoring
docker compose up -d

# 验证服务启动
docker compose ps
```

### 2. 启动交易系统（包含监控）

```bash
# 启动完整交易系统
python scripts/start_services.py --env dev

# 或仅启动核心服务+监控
python scripts/start_services.py --env dev --services clock mock_data quant_trading_metrics
```

### 3. 访问监控界面

- **Grafana**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9091
- **业务监控指标**: http://localhost:9007/metrics

## 📊 监控端点分布

### 系统指标端点

| 服务 | HTTP端口 | 监控端口 | 指标端点 |
|------|---------|---------|---------|
| Clock Service | 8001 | 9001 | http://localhost:9001/metrics |
| Mock Data Generator | 8002 | 9002 | http://localhost:9002/metrics |
| Qlib Online | 8003 | 9003 | http://localhost:9003/metrics |
| Decision Engine | 8004 | 9004 | http://localhost:9004/metrics |
| Tiger Adapter | 8005 | 9005 | http://localhost:9005/metrics |
| Order Persistence | 8006 | 9006 | http://localhost:9006/metrics |

### 业务指标端点

| 服务 | 端口 | 指标端点 | 说明 |
|------|-----|---------|------|
| Quant Trading Metrics | 9007 | http://localhost:9007/metrics | 量化交易业务指标 |

## 🔍 监控指标详解

### 1. 系统级指标

#### 服务健康状态
```
# 服务健康检查（1=健康，0=不健康）
trading_service_health{env="dev",service_name="clock"}

# 服务运行时间（秒）
trading_service_uptime_seconds{env="dev",service="clock"}
```

#### Kafka 指标
```
# 消息处理总数
trading_messages_total{service="clock",env="dev",topic="clock.v1",direction="outbound"}

# 端到端延迟分布
trading_message_latency_seconds{service="decision_engine",env="dev",topic="signals.dev.v1.momentum"}

# 消费者延迟
trading_consumer_lag_records{service="decision_engine",env="dev",topic="signals.dev.v1.momentum",partition="0"}

# 每分钟吞吐量
trading_throughput_per_minute{service="clock",env="dev",topic="clock.v1",direction="outbound"}
```

#### 错误监控
```
# 处理错误总数
trading_processing_errors_total{service="decision_engine",env="dev",type="validation_error"}

# SLO 违规总数
trading_slo_violations_total{service="decision_engine",env="dev",type="latency"}
```

### 2. 业务级指标

#### 信号监控
```
# 信号生成总数
quant_signals_total{env="dev",symbol="AAPL",strategy="momentum",signal_type="BUY",model="alpha158"}

# 信号事件时间（用于时间序列查询）
quant_signals_event_time{env="dev",symbol="AAPL",strategy="momentum",signal_type="BUY",model="alpha158",score="0.8500",signal_strength="0.7200",target_position="1000.0000",trace_id="abc123"}

# 信号分数分布
quant_signal_scores{env="dev",symbol="AAPL",strategy="momentum",model="alpha158"}

# 信号强度分布
quant_signal_strength{env="dev",symbol="AAPL",strategy="momentum"}
```

#### 模型指标
```
# 模型预测总数
quant_model_predictions_total{env="dev",model_name="alpha158",model_version="v20250916"}

# 模型置信度
quant_model_confidence{env="dev",model_name="alpha158",symbol="AAPL"}

# 模型特征数量
quant_model_feature_count{env="dev",model_name="alpha158",model_version="v20250916"}
```

#### 订单执行指标
```
# 订单总数
quant_orders_total{env="dev",symbol="AAPL",side="BUY",order_type="market",strategy="momentum",status="filled"}

# 订单事件时间
quant_orders_event_time{env="dev",symbol="AAPL",side="BUY",order_type="market",strategy="momentum",quantity="100",price="150.50",client_oid="order_123",trace_id="abc123"}

# 执行延迟分布
quant_execution_latency_seconds{env="dev",symbol="AAPL",strategy="momentum"}
```

#### 成交监控
```
# 成交总数
quant_fills_total{env="dev",symbol="AAPL",side="BUY",strategy="momentum"}

# 成交事件时间
quant_fills_event_time{env="dev",symbol="AAPL",side="BUY",order_type="market",strategy="momentum",quantity="100",price="150.45",client_oid="order_123",trace_id="abc123"}
```

#### 风险监控
```
# 风控拦截总数
quant_risk_blocks_total{env="dev",symbol="AAPL",strategy="momentum",block_reason="position_limit"}

# 风险敞口
quant_risk_exposure{env="dev",strategy="momentum",exposure_type="notional"}
```

#### 实时持仓和P&L
```
# 实时持仓
quant_position_sizes{env="dev",strategy="momentum",symbol="AAPL",side="long"}

# 实时P&L
quant_realtime_pnl{env="dev",strategy="momentum",symbol="AAPL"}
```

#### 转换率分析
```
# 各种转换率
quant_conversion_rates{env="dev",conversion_type="signal_to_order_momentum"}
quant_conversion_rates{env="dev",conversion_type="order_to_fill_momentum"}
```

#### 策略性能
```
# 策略性能指标
quant_strategy_performance{env="dev",strategy="momentum",metric_type="win_rate"}
quant_strategy_performance{env="dev",strategy="momentum",metric_type="avg_signal_strength"}
```

#### 账户状态
```
# 账户状态
quant_account_state{env="dev",metric="cash_balance"}
quant_account_state{env="dev",metric="total_equity"}
quant_account_state{env="dev",metric="total_pnl"}
```

## 📈 Grafana 仪表板使用

### 量化交易监控面板

**主要功能**：
- 实时信号生成监控
- 订单执行效率分析
- 成交质量监控
- 风险敞口跟踪
- 转换率分析
- 实时P&L展示

**关键图表**：
1. **信号质量分析**: 信号数量、分数分布、强度分布
2. **执行效率**: 执行延迟、下单成功率、成交率
3. **风险监控**: 风控拦截、仓位监控、实时P&L
4. **转换率漏斗**: 信号→订单→成交转换效率
5. **策略性能**: 胜率、平均信号强度、活跃标的数

### 系统可观测性面板

**主要功能**：
- 服务健康状态监控
- Kafka 消息流监控
- 系统性能指标
- 错误率和SLO监控
- 分布式链路追踪

**关键图表**：
1. **服务健康**: 服务状态、运行时间
2. **消息流监控**: 吞吐量、延迟、消费者延迟
3. **错误监控**: 错误率、SLO违规
4. **系统资源**: CPU、内存、网络

## 🔧 配置和定制

### Prometheus 配置

配置文件：`infrastructure/monitoring/prometheus.yml`

```yaml
global:
  scrape_interval: 1s          # 高频采集，支持高频交易监控
  evaluation_interval: 1s

scrape_configs:
  - job_name: 'clock-service'
    static_configs:
      - targets: ['host.docker.internal:9001']
  # ... 其他服务配置
```

**重要配置**：
- `scrape_interval: 1s`: 1秒采集间隔，适合高频交易监控
- `storage.tsdb.retention.time=7d`: 7天数据保留
- `host.docker.internal`: Docker 网络访问宿主机服务

### Grafana 配置

配置文件：`infrastructure/monitoring/grafana/`

```yaml
# docker-compose.yml 环境变量
environment:
  - GF_DEFAULT_LOCALE=zh-Hans          # 中文界面
  - GF_LIVE_MAX_CONNECTIONS=1000       # 最大连接数
  - GF_STREAMING_ENABLED=true          # 启用实时流
```

**自动配置**：
- 数据源自动配置（Prometheus）
- 仪表板自动导入
- 中文本地化支持

### 业务监控服务配置

配置文件：`services/monitoring/quant_trading_metrics_service.py`

**关键配置**：
```python
# SLO 配置
slo_config = SLOConfig(
    max_end_to_end_latency_seconds=5.0,    # 最大端到端延迟
    max_consumer_lag_records=50,           # 最大消费者延迟
    max_error_rate_per_minute=5.0          # 最大错误率
)

# 服务健康检查间隔
service_health_check_interval = 10  # 秒

# ClickHouse 持久化数据同步间隔
persistence_poll_interval = 30     # 秒
```

## 🚨 告警和SLO监控

### SLO 阈值

系统内置以下 SLO 阈值：

| 指标 | 阈值 | 说明 |
|------|------|------|
| 端到端延迟 | < 5秒 | 从信号生成到订单执行 |
| 消费者延迟 | < 50条消息 | Kafka 消费者延迟 |
| 错误率 | < 5次/分钟 | 处理错误频率 |

### 告警触发

当SLO阈值被违反时，系统会：
1. 增加 `trading_slo_violations_total` 计数器
2. 记录结构化告警日志
3. 在Grafana中显示告警状态

### 自定义告警

可以基于任何指标创建Grafana告警规则：

```yaml
# 示例：执行延迟告警
- alert: HighExecutionLatency
  expr: quant_execution_latency_seconds > 10
  for: 30s
  labels:
    severity: warning
  annotations:
    summary: "执行延迟过高"
    description: "{{ $labels.strategy }} 策略执行延迟超过 10 秒"
```

## 📋 日志和链路追踪

### 结构化日志

所有服务日志统一格式，汇总到 `logs/centralized.log`：

```json
{
  "timestamp": "2025-09-24T10:30:15.123456+00:00",
  "level": "info",
  "service": "decision_engine",
  "env": "dev",
  "trace_id": "abc123def456",
  "span_id": "789ghi012",
  "message": "订单生成成功",
  "symbol": "AAPL",
  "strategy": "momentum",
  "client_oid": "order_12345"
}
```

### 分布式链路追踪

使用 OpenTelemetry 实现分布式追踪：

**trace_id 传播路径**：
```
信号生成 → Decision Engine → Tiger Adapter → 订单执行
    ↓           ↓                ↓              ↓
 trace_id   trace_id         trace_id       trace_id
```

**查看链路追踪**：
- 在日志中搜索相同的 `trace_id`
- 在Grafana中按 `trace_id` 过滤指标
- 使用专业追踪工具（如Jaeger）可视化调用链

## 🛠️ 故障排查

### 常见问题

#### 1. 监控服务无法访问

**症状**：无法访问 Grafana 或 Prometheus
**排查步骤**：
```bash
# 检查 Docker 服务状态
docker compose -f infrastructure/monitoring/docker-compose.yml ps

# 检查日志
docker compose -f infrastructure/monitoring/docker-compose.yml logs

# 重启服务
docker compose -f infrastructure/monitoring/docker-compose.yml restart
```

#### 2. 指标数据缺失

**症状**：Grafana 中看不到某些指标
**排查步骤**：
```bash
# 检查业务监控服务状态
python scripts/start_services.py --action status

# 检查指标端点
curl http://localhost:9007/metrics

# 检查 Prometheus 目标状态
# 访问 http://localhost:9091/targets
```

#### 3. 高延迟告警

**症状**：频繁的 SLO 违规告警
**排查步骤**：
```bash
# 检查系统资源
python scripts/health_check.py

# 检查 Kafka 延迟
# 在 Grafana 中查看 trading_consumer_lag_records

# 检查服务日志
tail -f logs/centralized.log | grep "slo_violation"
```

### 性能优化

#### 1. 减少指标基数

避免在标签中使用高基数值（如时间戳、订单ID）：
```python
# ❌ 错误：高基数标签
metric.labels(order_id="order_12345")

# ✅ 正确：低基数标签
metric.labels(order_type="market")
```

#### 2. 优化采集间隔

根据需求调整采集间隔：
```yaml
# 高频交易监控
scrape_interval: 1s

# 一般业务监控
scrape_interval: 5s
```

#### 3. 数据保留策略

配置合适的数据保留时间：
```yaml
# Prometheus 配置
--storage.tsdb.retention.time=7d        # 7天保留
--storage.tsdb.min-block-duration=5m    # 最小块时长
--storage.tsdb.max-block-duration=2h    # 最大块时长
```

## 📚 最佳实践

### 1. 监控指标设计

- **业务指标优先**：关注业务KPI（信号质量、执行效率、P&L）
- **分层监控**：系统层 + 业务层 + 用户体验层
- **标签规范**：使用一致的标签命名和层次结构

### 2. 告警策略

- **分级告警**：Critical > Warning > Info
- **避免告警疲劳**：合理设置阈值和持续时间
- **可操作性**：每个告警都应该有明确的处理步骤

### 3. 仪表板设计

- **用户导向**：不同角色看不同的仪表板
- **关键指标突出**：重要指标放在显眼位置
- **钻取能力**：从概览到详情的逐层钻取

### 4. 数据治理

- **指标生命周期管理**：及时清理不再使用的指标
- **文档维护**：保持指标文档的更新
- **版本管理**：指标变更要有版本控制

## 🔗 相关文档

- [系统架构文档](SYSTEM_STATUS.md)
- [订单状态管理](ORDER_STATE_MANAGEMENT.md)
- [使用指南](../使用指南.md)
- [README](../README.md)

## 🆘 支持和反馈

如有问题或建议，请：
1. 查看日志文件：`logs/centralized.log`
2. 检查服务健康：`python scripts/health_check.py`
3. 提交Issue或联系技术支持

---

*最后更新：2025-09-24*
