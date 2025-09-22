# 美股交易系统文档

## 📋 核心文档

- **[SYSTEM_STATUS.md](SYSTEM_STATUS.md)** ⭐ **系统架构与实施状态** - 完整的架构设计图对照和当前实施状态
- **[ORDER_STATE_MANAGEMENT.md](ORDER_STATE_MANAGEMENT.md)** 🔄 **订单状态管理架构** - 订单状态同步、数据流和恢复机制详解

## 🎯 快速开始

```bash
# 1. 系统健康检查
python scripts/health_check.py --env dev

# 2. 离线训练与导出
python research/offline/train_and_export.py

# 3. 启动核心服务
python scripts/start_services.py --env dev
```

## 🏗️ 系统架构

基于 **Kafka + Qlib + ClickHouse** 的事件驱动架构：

- ✅ **基础设施**: 70% 完成 (Kafka + ClickHouse + Clock Service)
- ⚠️ **在线推理**: 框架完成（Alpha158 单模型），多模型融合待实现

详细架构和实施状态请查看 **[SYSTEM_STATUS.md](SYSTEM_STATUS.md)**
