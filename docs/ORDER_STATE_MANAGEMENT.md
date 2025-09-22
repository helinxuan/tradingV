# 订单状态管理架构文档

## 📋 概述

本文档详细说明了交易系统中订单状态管理的架构设计、数据流和状态同步机制。这是系统核心组件之一，确保订单状态的实时性和一致性。

## 🏗️ 架构设计

### 核心原则

1. **实时性优先**: 待处理订单需要实时状态更新
2. **数据一致性**: 内存、Kafka、ClickHouse 三重保障
3. **状态完整性**: 处理所有订单状态变化（pending → filled/cancelled/rejected）
4. **资金管理**: 订单取消/拒绝时正确释放预占资金

### 数据流向图

```mermaid
graph TD
    A[决策引擎] -->|发送订单| B[Kafka orders topic]
    B --> C[执行适配器]
    C -->|状态更新| B
    B -->|监听状态| A
    B -->|持久化| D[ClickHouse]
    
    A -->|实时状态| E[pending_orders 内存]
    A -->|监听成交| F[Kafka fills topic]
    
    G[前端] -->|查询| E
    H[监控] -->|查询| D
```

## 🔄 订单状态生命周期

### 状态定义

| 状态 | 描述 | 内存存储 | ClickHouse | 前端显示 |
|------|------|----------|------------|----------|
| `pending` | 待处理 | ✅ | ✅ | ✅ |
| `submitted` | 已提交 | ✅ | ✅ | ✅ |
| `partial` | 部分成交 | ✅ | ✅ | ✅ |
| `filled` | 完全成交 | ❌ | ✅ | ❌ |
| `cancelled` | 已取消 | ❌ | ✅ | ❌ |
| `rejected` | 已拒绝 | ❌ | ✅ | ❌ |

### 状态转换

```text
pending → submitted → partial → filled
   ↓         ↓         ↓
cancelled  cancelled  cancelled
   ↓         ↓         ↓
rejected   rejected   rejected
```

## 💾 数据存储策略

### 1. 内存存储 (`DecisionEngine.pending_orders`)

**用途**: 实时风控检查和前端显示
**特点**: 
- ✅ 毫秒级响应
- ❌ 服务重启丢失
- ✅ 实时状态更新

```python
self.pending_orders: Dict[str, Dict[str, Any]] = {
    "ORD_20250922_000001": {
        "client_oid": "ORD_20250922_000001",
        "symbol": "AAPL",
        "side": "buy",
        "quantity": 100,
        "price": 150.0,
        "status": "pending",
        "create_time": "2025-09-22T10:00:00Z",
        "account_id": "account_123",
        "user_id": "user_456"
    }
}
```

### 2. Kafka 事件流

**用途**: 实时状态同步和事件驱动
**特点**:
- ✅ 实时事件流
- ✅ 解耦架构
- ❌ 不是状态存储

**Topics**:
- `orders.unified.{env}.v1.core` - 订单状态更新
- `fills.{env}.v1.core` - 成交信息

### 3. ClickHouse 持久化

**用途**: 历史查询和系统恢复
**特点**:
- ✅ 持久化存储
- ✅ 历史查询
- ❌ 有延迟（秒级）

**表结构**:
```sql
CREATE TABLE trading.orders_unified_core (
    client_oid String,
    broker_oid String,
    symbol String,
    side Enum8('buy' = 1, 'sell' = 2),
    order_type Enum8('market' = 1, 'limit' = 2, 'stop' = 3, 'stop_limit' = 4),
    quantity UInt32,
    price Decimal(10, 2),
    status Enum8('pending' = 1, 'submitted' = 2, 'partial' = 3, 'filled' = 4, 'cancelled' = 5, 'rejected' = 6),
    strategy String,
    signal_id String,
    account_id String,
    user_id String,
    create_time DateTime,
    update_time DateTime,
    env String,
    trace_id String,
    ingest_time DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(update_time)
```

## 🔧 关键实现

### 1. 订单状态消费者

```python
async def _start_order_consumer(self):
    """启动订单状态消费者"""
    order_topic = self.config.kafka_topics.format(
        env=self.config.env.env,
        topic_type="orders",
    )
    self.order_consumer = AsyncConsumer(
        self.config,
        [order_topic],
        "decision_engine_orders",
        self._handle_order_status_update,
        observability=self.observability,
    )
    await self.order_consumer.start()
```

### 2. 状态更新处理

```python
async def _handle_order_status_update(self, envelope: MessageEnvelope):
    """处理订单状态更新"""
    payload = envelope.payload or {}
    client_oid = payload.get("client_oid")
    status = payload.get("status", "").lower()
    
    # 只处理我们发出的订单状态更新
    if client_oid not in self.pending_orders:
        return
        
    # 更新内存中的订单状态
    self.pending_orders[client_oid].update({
        "status": status,
        "update_time": datetime.now(timezone.utc).isoformat(),
        "broker_oid": payload.get("broker_oid") or self.pending_orders[client_oid].get("broker_oid"),
    })
    
    # 如果订单完成，从待处理列表中移除
    if status in {"filled", "cancelled", "rejected"}:
        removed_order = self.pending_orders.pop(client_oid, None)
        if removed_order:
            # 如果是取消或拒绝，需要释放预占用的资金
            if status in {"cancelled", "rejected"}:
                await self._release_order_capital(removed_order)
```

### 3. 资金释放机制

```python
async def _release_order_capital(self, order: Dict[str, Any]):
    """释放被取消/拒绝订单占用的资金"""
    if order.get("side") == "buy":
        # 买单被取消，释放预占用资金
        notional = float(order.get("notional", 0))
        if notional > 0:
            self.available_capital += notional
            logger.info("释放订单占用资金",
                       client_oid=order.get("client_oid"),
                       released_amount=notional,
                       new_available_capital=self.available_capital)
```

## 🔄 状态恢复机制

### 启动时恢复

```python
async def _load_pending_orders(self):
    """从数据库恢复待处理订单"""
    query = """
    SELECT client_oid, symbol, side, order_type, quantity, price, 
           strategy, signal_id, status, create_time
    FROM trading.orders_unified_core
    WHERE env = %(env)s 
      AND account_id = %(account_id)s
      AND status IN ('pending', 'submitted', 'partial')
    ORDER BY create_time DESC
    """
    
    # 恢复所有未完成的订单，然后根据时间进行分类处理
    for row in results:
        # 所有订单都恢复，但标记过期订单
        if create_time < stale_threshold:
            order["is_stale"] = True
            logger.warning("发现过期待处理订单", ...)
        self.pending_orders[client_oid] = order
```

### 过期订单处理

```python
async def _handle_stale_orders(self):
    """处理过期的待处理订单"""
    stale_orders = [
        (client_oid, order) for client_oid, order in self.pending_orders.items()
        if order.get("is_stale", False)
    ]
    
    for client_oid, order in stale_orders:
        logger.warning("过期订单需要人工处理",
                      client_oid=client_oid,
                      symbol=order["symbol"],
                      suggestion="建议检查broker端状态并手动处理")
```

## 🚨 关键问题与解决方案

### 问题1: 订单状态不同步

**现象**: 订单被取消/拒绝后，`pending_orders` 中仍然存在
**原因**: 决策引擎只监听 `fills` topic，不监听 `orders` topic
**解决**: 添加 `orders` topic 消费者，处理所有状态变化

### 问题2: 资金占用不释放

**现象**: 取消的买单资金没有释放
**原因**: 缺少资金释放逻辑
**解决**: 在订单取消/拒绝时释放预占资金

### 问题3: 重启后状态不一致

**现象**: 服务重启后恢复的"待处理"订单可能已经完成
**原因**: 只恢复最近1小时的订单
**解决**: 恢复所有未完成订单，标记过期订单

## 📊 监控指标

### 关键指标

1. **待处理订单数量**: `len(pending_orders)`
2. **订单状态分布**: 各状态订单数量
3. **过期订单数量**: `is_stale=True` 的订单数量
4. **状态更新延迟**: 从执行适配器到决策引擎的延迟

### 告警规则

- 待处理订单数量 > 100
- 过期订单数量 > 10
- 状态更新延迟 > 5秒

## 🧪 测试验证

### 测试脚本

```bash
# 运行状态恢复测试
python scripts/test_state_recovery.py --env dev --verbose
```

### 测试覆盖

- ✅ 订单序列号恢复
- ✅ 待处理订单恢复
- ✅ 交易状态恢复
- ✅ 订单频率计数器恢复
- ✅ 资金状态恢复

## 📈 性能优化

### 内存优化

- 定期清理已完成的订单
- 限制 `pending_orders` 大小
- 使用更高效的数据结构

### 查询优化

- ClickHouse 分区策略
- 索引优化
- 缓存热点数据

## 🔮 未来改进

1. **分布式锁**: 多实例部署时的状态同步
2. **状态机**: 更严格的订单状态转换控制
3. **事件溯源**: 完整的订单状态变更历史
4. **实时同步**: WebSocket 推送给前端

## 📚 相关文档

- [SYSTEM_STATUS.md](SYSTEM_STATUS.md) - 系统架构总览
- [README.md](README.md) - 快速开始指南

---

**最后更新**: 2025-09-22
**版本**: v1.0
**状态**: ✅ 已实施并测试通过



