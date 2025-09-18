# ClickHouse 配置管理

## 🎯 问题解决

### 原问题：硬编码IP地址
```sql
-- ❌ 硬编码方式 - 不推荐
CREATE TABLE trading.fills_stg (
    raw String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '103.121.95.96:9094',  -- 硬编码生产IP
    ...
```

### 解决方案：动态配置管理

#### 1. 环境配置文件 (.env)
```bash
# Trading System Environment Variables
TRADING_ENV=dev

# Kafka - dev环境
TRADING_KAFKA_BOOTSTRAP_SERVERS=192.168.0.3:9094
TRADING_KAFKA_GROUP_ID_PREFIX=trading

# ClickHouse - dev环境  
TRADING_CLICKHOUSE_HOST=192.168.0.3
TRADING_CLICKHOUSE_PORT=9000
TRADING_CLICKHOUSE_HTTP_PORT=8124
TRADING_CLICKHOUSE_DATABASE=trading
TRADING_CLICKHOUSE_USER=default
TRADING_CLICKHOUSE_PASSWORD=123456
```

#### 2. 动态DDL生成器 (generate_ddl.py)
```python
#!/usr/bin/env python3
"""
根据环境变量动态生成ClickHouse DDL
避免硬编码配置，支持多环境部署
"""

def generate_kafka_table(config, table_name, topic, consumers=1):
    return f"""
CREATE TABLE {config['database']}.{table_name} (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = '{topic}',
    kafka_group_name = '{config['kafka_group_prefix']}_{table_name}',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = {consumers};
"""
```

#### 3. 使用方法
```bash
# 1. 激活虚拟环境并加载 .env（由 init.py 生成）
# Windows PowerShell
venv\Scripts\Activate.ps1
# Linux/macOS
source venv/bin/activate

# 2. 生成 Kafka 表更新 SQL（如需更新 KafkaEngine 配置）
python infrastructure/clickhouse/generate_ddl.py

# 3. 初始化/更新表结构（推荐通过初始化脚本执行 ddl.sql）
python init.py --env dev

# 或者手动在 ClickHouse HTTP 接口执行 ddl.sql（需先替换占位符）
# 将 ddl.sql 中的 ${KAFKA_BOOTSTRAP_SERVERS} 替换为实际地址后执行
```

## 🏗️ 多环境配置

### 开发环境 (.env.dev)
```bash
TRADING_ENV=dev
TRADING_KAFKA_BOOTSTRAP_SERVERS=192.168.0.3:9094
TRADING_CLICKHOUSE_HOST=192.168.0.3
```

### 测试环境 (.env.test) 
```bash
TRADING_ENV=test
TRADING_KAFKA_BOOTSTRAP_SERVERS=test-kafka:9092
TRADING_CLICKHOUSE_HOST=test-clickhouse
```

### 生产环境 (.env.prod)
```bash
TRADING_ENV=prod
TRADING_KAFKA_BOOTSTRAP_SERVERS=prod-kafka-cluster:9092
TRADING_CLICKHOUSE_HOST=prod-clickhouse-cluster
```

## 📊 当前系统状态

### ✅ 已完成
- Kafka摄入表配置已更新到本地环境 (192.168.0.3:9094)
- VWAP分步计算架构实现 (方案2)
- 21个表/视图成功创建和配置
- 动态配置生成器已就绪

### 🔧 配置验证
```sql
-- 查看Kafka表配置
SELECT name, engine_full 
FROM system.tables 
WHERE database = 'trading' AND name LIKE '%_stg';

-- 验证VWAP计算表
SELECT count() FROM trading.market_bars_5m_vwap_intermediate;
```

## 🚀 最佳实践

### 1. 配置管理
- ✅ 使用环境变量而非硬编码
- ✅ 不同环境使用不同配置文件
- ✅ 敏感信息不提交到版本控制
- ✅ 配置更改通过脚本自动化

### 2. 部署流程
```bash
# 1. 选择环境并生成基础配置
python init.py --env dev

# 2. 生成 Kafka 表更新 SQL（可选）
python infrastructure/clickhouse/generate_ddl.py

# 3. 应用 DDL（通过 init.py 已执行；或将生成的 SQL 导入 ClickHouse）

# 4. 验证 ClickHouse 连接
python - <<'PY'
import os, requests
host = os.getenv('TRADING_CLICKHOUSE_HOST','localhost')
port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT','8124')
user = os.getenv('TRADING_CLICKHOUSE_USER','default')
password = os.getenv('TRADING_CLICKHOUSE_PASSWORD','')
url=f"http://{host}:{port}"
r=requests.post(url,data='SELECT version()',auth=(user,password) if password else None, timeout=5)
print('Status:', r.status_code, 'Body:', r.text[:60])
PY
```

### 3. 故障排除
```python
# 检查配置（示例）
from dotenv import load_dotenv
import os
load_dotenv()
print('环境:', os.getenv('TRADING_ENV'))
print('Kafka:', os.getenv('TRADING_KAFKA_BOOTSTRAP_SERVERS'))
print('ClickHouse:', os.getenv('TRADING_CLICKHOUSE_HOST'))
```

## 🎯 技术架构优势

### 灵活性
- 支持多环境无缝切换
- 配置与代码分离
- 动态配置生成

### 可维护性  
- 统一配置管理
- 自动化部署脚本
- 版本控制友好

### 安全性
- 敏感信息环境变量管理
- 生产配置隔离
- 配置验证机制

---

**总结**: 通过动态配置管理，我们解决了硬编码IP地址的问题，实现了环境配置的灵活管理，为多环境部署奠定了基础。