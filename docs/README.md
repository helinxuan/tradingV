# 美股交易系统文档

## 📋 核心文档

- **[SYSTEM_STATUS.md](SYSTEM_STATUS.md)** ⭐ **系统架构与实施状态** - 完整的架构设计图对照和当前实施状态

## 🎯 快速开始

```bash
# 1. 验证数据和系统状态
python verify_data.py

# 2. 开始量化研究  
python research/qlib_offline/train.py

# 3. 系统健康检查
python scripts/health_check.py --env dev
```

## 🏗️ 系统架构

基于 **Kafka + Qlib + ClickHouse** 的事件驱动架构：

- ✅ **基础设施**: 70% 完成 (Kafka + ClickHouse + Clock Service)
- ✅ **数据完整**: 8994只美股，21年历史数据  
- ⚠️ **服务层**: 30% 待开发 (Qlib Online + Decision Engine)

详细架构和实施状态请查看 **[SYSTEM_STATUS.md](SYSTEM_STATUS.md)**
