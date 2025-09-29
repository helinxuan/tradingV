# ClickHouse 配置管理

## 🎯 新的 Kafka → ClickHouse 链路

### 目标：移除 KafkaEngine `_stg` 表
- 所有 `_stg` KafkaEngine 表及物化视图已经从 `ddl.sql` 中删除。
- 行情、信号、订单、成交等数据由持久化服务直接批量写入 `_core` 表。
- 减少 ClickHouse 消费 Kafka 的压力，避免 KafkaEngine 队列堆积风险。

### 新方案亮点
- ✅ **Kafka Consumer 直写**：`services/data/clickhouse_ingest_service.py` 与 `services/execution/order_persistence_service.py` 直接消费 Kafka 并批量插入 ClickHouse。
- ✅ **批处理落库**：消费端在内存中整理批量记录，统一调用 ClickHouse HTTP 接口，降低写入延迟。
- ✅ **配置无侵入**：`ddl.sql` 仅保留 `_core` 表结构，可重复执行，兼容开发/纸盘/实盘环境。
- ✅ **运行监控**：新服务自带 `/health` 健康检查与 Prometheus 指标，方便排查数据延迟。

## ⚙️ 环境配置

### 1. 环境变量 (`.env`)
```bash
# Trading System Environment Variables
TRADING_ENV=dev

# Kafka
TRADING_KAFKA_BOOTSTRAP_SERVERS=192.168.0.3:9094
TRADING_KAFKA_GROUP_ID_PREFIX=trading

# ClickHouse
TRADING_CLICKHOUSE_HOST=192.168.0.3
TRADING_CLICKHOUSE_PORT=9000
TRADING_CLICKHOUSE_HTTP_PORT=8124
TRADING_CLICKHOUSE_DATABASE=trading
TRADING_CLICKHOUSE_USER=default
TRADING_CLICKHOUSE_PASSWORD=123456

# 可选：需要同时监听多个策略信号时使用
TRADING_SIGNAL_STRATEGIES=momentum,mean_reversion
```

### 2. 初始化数据库结构
```bash
# 初始化 Kafka/ClickHouse/配置等
python init.py --env dev

# 或者仅执行 DDL
cat infrastructure/clickhouse/ddl.sql | \
curl -u default:123456 "http://$TRADING_CLICKHOUSE_HOST:$TRADING_CLICKHOUSE_HTTP_PORT" \
     -d @-
```

## 🚀 数据落地服务

### 1. 启动核心服务
```bash
# 推荐通过统一脚本启动
python scripts/start_services.py --env dev --services clickhouse_ingest,order_persistence

# 或分别启动
python -m services.data.clickhouse_ingest_service --env dev --port 8007
python -m services.execution.order_persistence_service --env dev --port 8006
```

### 2. 服务职责
| 服务 | Kafka Topic | ClickHouse 表 |
|------|-------------|----------------|
| `clickhouse_ingest_service` | `market.{env}.v1`、`signals.{env}.v1.{strategy}` | `trading.market_bars_1m_core`、`trading.signals_core` |
| `order_persistence_service` | `orders.unified.{env}.v1.core`、`fills.{env}.v1.core`、`risk.{env}.v1.events` | `trading.orders_unified_core`、`trading.fills_core`、`trading.risk_events` 等 |

两者均内置批处理插入逻辑，并在健康检查中暴露最近一次写入时间与累计写入行数。

## 📊 状态验证

```sql
-- 查看表结构（不再存在 *_stg 表）
SHOW TABLES FROM trading;

-- 检查最近数据
SELECT symbol, timestamp, close
FROM trading.market_bars_1m_core
ORDER BY timestamp DESC
LIMIT 10;

SELECT strategy, symbol, timestamp, signal_strength
FROM trading.signals_core
ORDER BY timestamp DESC
LIMIT 10;
```

## 🚀 部署流程（建议）
1. `python init.py --env dev` 初始化 Kafka Topic 与 ClickHouse 表结构。
2. `python scripts/start_services.py --env dev` 启动默认服务（已包含 `clickhouse_ingest` 与 `order_persistence`）。
3. 通过 `http://localhost:8007/health`、`http://localhost:8006/health` 检查数据落地服务状态。
4. 使用 Grafana/Prometheus 或 CLI 查询确认 `_core` 表持续有新数据写入。

## 🔧 故障排查
- 若 `/health` 返回 `warning`，查看日志目录 `logs/clickhouse_ingest_*.log` 定位失败原因。
- 确认 Kafka Topic 有持续消息，可使用 `monitor_signals.py` 或 `monitor_system.py` 辅助验证。
- 使用 `scripts/health_check.py` 运行全链路检查，确保 Kafka/ClickHouse/服务均可访问。

---

通过新的 Kafka Consumer 直写方案，我们彻底移除了 `_stg` KafkaEngine 表，降低了 ClickHouse 与 Kafka 的耦合度，并让数据落地流程完全可控、可观测、易扩展。
