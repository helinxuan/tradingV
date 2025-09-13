#!/usr/bin/env python3
"""
动态生成ClickHouse DDL的脚本
根据环境变量生成配置，避免硬编码
"""

import os
from dotenv import load_dotenv
from pathlib import Path

def load_env_config():
    """加载环境配置"""
    load_dotenv()
    
    config = {
        'env': os.getenv('TRADING_ENV', 'dev'),
        'kafka_bootstrap': os.getenv('TRADING_KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        'kafka_group_prefix': os.getenv('TRADING_KAFKA_GROUP_ID_PREFIX', 'trading'),
        'clickhouse_database': os.getenv('TRADING_CLICKHOUSE_DATABASE', 'trading'),
    }
    
    print(f"当前环境: {config['env']}")
    print(f"Kafka Bootstrap: {config['kafka_bootstrap']}")
    print(f"数据库: {config['clickhouse_database']}")
    
    return config

def generate_ddl_template(config):
    """生成DDL模板"""
    
    ddl_template = f"""-- ClickHouse DDL for Trading System
-- 环境: {config['env']}
-- 自动生成时间: $(date)

-- 创建数据库
CREATE DATABASE IF NOT EXISTS {config['clickhouse_database']};

-- ========================================
-- 1. Kafka 摄入层 (_stg tables)
-- ========================================

-- 市场数据摄入表
CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.market_bars_1m_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'trading.market_live.v1',
    kafka_group_name = '{config['kafka_group_prefix']}_market',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2
COMMENT 'Kafka摄入表：1分钟市场数据（实时行情）';

-- 信号数据摄入表
CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.signals_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'signals.live.v1.all',
    kafka_group_name = '{config['kafka_group_prefix']}_signals',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：交易信号数据（全量）';

-- 订单数据摄入表
CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.orders_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'orders.unified.live.v1.core',
    kafka_group_name = '{config['kafka_group_prefix']}_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：统一订单（核心）';

-- 成交数据摄入表
CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.fills_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'fills.live.v1.core',
    kafka_group_name = '{config['kafka_group_prefix']}_fills',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：成交数据（核心）';

-- ========================================
-- 2. 核心存储层 (_core tables)
-- ========================================

-- 分钟K线核心表
CREATE TABLE IF NOT EXISTS {config['clickhouse_database']}.market_bars_1m_core (
    symbol String COMMENT '股票代码',
    timestamp DateTime64(3, 'UTC') COMMENT '时间戳',
    open Decimal(10, 2) COMMENT '开盘价',
    high Decimal(10, 2) COMMENT '最高价',
    low Decimal(10, 2) COMMENT '最低价',
    close Decimal(10, 2) COMMENT '收盘价',
    volume UInt64 COMMENT '成交量',
    vwap Decimal(10, 2) COMMENT 'VWAP',
    trades_count UInt32 COMMENT '成交笔数',
    env String COMMENT '环境标识',
    trace_id String COMMENT '追踪ID',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp)
TTL timestamp + INTERVAL 90 DAY
SETTINGS index_granularity = 8192
COMMENT '分钟K线数据表';

-- 其他核心表定义...
-- (这里可以继续添加其他表的定义)

-- ========================================
-- 3. 物化视图 (Materialized Views)
-- ========================================

-- 从 Kafka 到核心表的物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS {config['clickhouse_database']}.market_bars_1m_mv TO {config['clickhouse_database']}.market_bars_1m_core AS
SELECT
    JSONExtractString(raw, 'payload.symbol') AS symbol,
    parseDateTimeBestEffort(JSONExtractString(raw, 'payload.timestamp')) AS timestamp,
    JSONExtractFloat(raw, 'payload.open') AS open,
    JSONExtractFloat(raw, 'payload.high') AS high,
    JSONExtractFloat(raw, 'payload.low') AS low,
    JSONExtractFloat(raw, 'payload.close') AS close,
    JSONExtractUInt(raw, 'payload.volume') AS volume,
    JSONExtractFloat(raw, 'payload.vwap') AS vwap,
    JSONExtractUInt(raw, 'payload.trades_count') AS trades_count,
    JSONExtractString(raw, 'env') AS env,
    JSONExtractString(raw, 'trace_id') AS trace_id,
    now64(3) AS ingest_time
FROM {config['clickhouse_database']}.market_bars_1m_stg
WHERE JSONExtractString(raw, 'env') != 'replay' OR JSONExtractString(raw, 'is_replay') = '0';
"""

    return ddl_template

def update_existing_kafka_tables(config):
    """更新现有Kafka表的配置"""
    
    update_sql = f"""
-- 更新Kafka表配置
-- 注意：这需要删除并重新创建Kafka表

-- 删除现有Kafka表
DROP TABLE IF EXISTS {config['clickhouse_database']}.market_bars_1m_stg;
DROP TABLE IF EXISTS {config['clickhouse_database']}.signals_stg;
DROP TABLE IF EXISTS {config['clickhouse_database']}.orders_stg;
DROP TABLE IF EXISTS {config['clickhouse_database']}.fills_stg;

-- 重新创建Kafka表（使用新配置）
CREATE TABLE {config['clickhouse_database']}.market_bars_1m_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'trading.market_live.v1',
    kafka_group_name = '{config['kafka_group_prefix']}_market',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2
COMMENT 'Kafka摄入表：1分钟市场数据（实时行情）';

CREATE TABLE {config['clickhouse_database']}.signals_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'signals.live.v1.all',
    kafka_group_name = '{config['kafka_group_prefix']}_signals',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：交易信号数据（全量）';

CREATE TABLE {config['clickhouse_database']}.orders_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'orders.unified.live.v1.core',
    kafka_group_name = '{config['kafka_group_prefix']}_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：统一订单（核心）';

CREATE TABLE {config['clickhouse_database']}.fills_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '{config['kafka_bootstrap']}',
    kafka_topic_list = 'fills.live.v1.core',
    kafka_group_name = '{config['kafka_group_prefix']}_fills',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：成交数据（核心）';
"""
    
    return update_sql

def main():
    """主函数"""
    print("🔧 ClickHouse DDL动态配置生成器")
    print("=" * 50)
    
    # 加载配置
    config = load_env_config()
    
    # 生成更新SQL
    update_sql = update_existing_kafka_tables(config)
    
    # 保存到文件
    output_file = Path(__file__).parent / "update_kafka_config.sql"
    with open(output_file, 'w', encoding='utf-8') as f:
        f.write(update_sql)
    
    print(f"\\n✅ 生成配置更新文件: {output_file}")
    print("\\n🚀 执行步骤:")
    print("1. 检查生成的SQL文件")
    print("2. 执行update_kafka_config.sql更新Kafka配置")
    print("3. 重启相关服务")
    
    return output_file

if __name__ == '__main__':
    main()