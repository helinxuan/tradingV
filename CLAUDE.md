# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目概述

这是一个基于 Kafka + Qlib + ClickHouse 的美股分钟级自动化交易系统，采用事件驱动架构。

## 常用命令

### 初始化系统
```bash
# 初始化整个系统（创建Kafka topics，初始化ClickHouse数据库）
python init.py --env dev

# 可选环境: dev, paper, live
python init.py --env paper
```

### 启动服务
```bash
# 启动核心服务（需按顺序）
# 1. Clock Service（权威时钟服务）
python services/clock/clock_service.py

# 2. Tiger Collector（数据采集）
python services/data_collectors/tiger/tiger_collector.py

# 3. Qlib Online（在线推理）
python services/qlib_online/qlib_online_service.py

# 4. Decision Engine（风控决策）
python services/decision/decision_engine.py

# 5. Tiger Adapter（订单执行）
python services/execution/tiger_adapter/tiger_adapter.py
```

### 模型训练与回测
```bash
# 运行离线训练
python research/qlib_offline/train.py
```

### 代码质量检查
```bash
# 代码格式化
black .

# 代码检查
ruff check .

# 类型检查
mypy .
```

## 核心架构

### 事件驱动架构
系统采用基于 Kafka 的事件驱动架构，服务间通过消息通信：

1. **Clock Service** → 发送时钟事件到 `clock.v1` topic
2. **Tiger Collector** → 采集行情数据到 `market.{env}.v1` topic  
3. **Qlib Online** → 消费时钟和行情事件，生成信号到 `signals.{env}.v1.{strategy}` topic
4. **Decision Engine** → 消费信号，生成订单到 `orders.unified.{env}.v1.core` topic
5. **Tiger Adapter** → 执行订单，返回成交到 `fills.{env}.v1.core` topic

所有数据最终通过 Kafka 流入 ClickHouse 进行持久化存储。

### 消息契约规范
所有 Kafka 消息必须包含 Envelope 标准格式：
- `schema_ver`: 消息版本
- `trace_id`: 全链路追踪ID
- `env`: 环境标识 (dev/paper/live)
- `event_time`: 事件时间 (UTC)
- `payload`: 业务数据

### 数据存储架构
ClickHouse 采用分层存储：
- `_stg` 层: KafkaEngine 原始摄入
- `_core` 层: 物化视图清洗去重
- `_agg` 层: 预聚合加速查询

## 环境配置

### 配置文件位置
- `.env`: 环境变量配置（Kafka、ClickHouse、Tiger API）
- `configs/base.py`: 基础配置类定义
- `configs/tiger_config.py`: Tiger API 相关配置
- `configs/{env}.yaml`: 各环境专用配置（自动生成）

### 环境变量
系统使用 `TRADING_` 前缀的环境变量：
- `TRADING_ENV`: 运行环境 (dev/paper/live)
- `TRADING_KAFKA_BOOTSTRAP_SERVERS`: Kafka 地址
- `TRADING_CLICKHOUSE_HOST/PORT`: ClickHouse 连接信息
- `TRADING_TIGER_*`: Tiger API 配置

### 开发环境配置
当前配置为连接远程开发环境的 Kafka 和 ClickHouse：
- Kafka: 192.168.0.3:9092
- ClickHouse: 192.168.0.3:9000 (Native) / 8124 (HTTP)

## 风控与安全

### 环境隔离
- **dev**: 开发测试环境
- **paper**: 模拟盘环境（实时数据，模拟交易）
- **live**: 实盘环境（需要白名单授权）

### 风控限制
- 单股最大仓位: 20%
- 总仓位上限: 95%
- 止损比例: 5%
- 订单频率限制: 10/分钟，100/天

### 紧急操作
系统预留了 Kill Switch 机制，可通过 admin topic 发送紧急指令停止交易。

## 性能指标

### 延迟要求
- 行情到信号: < 500ms (P95)
- 信号到订单: < 200ms (P95)  
- 端到端延迟: < 1s (P95)

### 系统可用性
- 目标可用性: 99.9%
- 数据完整性: 99.99%
- 故障恢复时间: < 1分钟

## 开发注意事项

1. **消息幂等性**: 所有消息处理必须支持幂等，避免重复下单
2. **异步优先**: 使用 asyncio 进行异步编程，提高并发性能
3. **结构化日志**: 使用 structlog 记录结构化日志，便于追踪和分析
4. **类型注解**: 所有函数和方法都需要添加类型注解
5. **错误处理**: 实现优雅降级，避免单点故障影响整体系统
6. **监控埋点**: 关键路径添加监控指标，使用 Prometheus 格式

## 依赖管理

主要依赖包括：
- `kafka-python`: Kafka 客户端
- `clickhouse-driver`: ClickHouse 客户端
- `tigeropen`: Tiger API SDK
- `pandas/numpy`: 数据处理
- `structlog`: 结构化日志
- `pydantic`: 配置和数据验证

注意：Qlib 暂时注释以避免 Jupyter 依赖问题，需要时再启用。