-- ClickHouse DDL for Trading System
-- 数据库和表结构定义

-- 创建数据库
CREATE DATABASE IF NOT EXISTS trading;
CREATE DATABASE IF NOT EXISTS market;

-- ========================================
-- 1. Kafka 摄入层 (_stg tables)
-- ========================================

-- 市场数据摄入表
CREATE TABLE IF NOT EXISTS market.bars_1m_stg (
    raw String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'localhost:9092',
    kafka_topic_list = 'market.live.v1',
    kafka_group_name = 'clickhouse_market',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2;

-- 信号数据摄入表
CREATE TABLE IF NOT EXISTS trading.signals_stg (
    raw String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'localhost:9092',
    kafka_topic_list = 'signals.live.v1.all',
    kafka_group_name = 'clickhouse_signals',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- 订单数据摄入表
CREATE TABLE IF NOT EXISTS trading.orders_stg (
    raw String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'localhost:9092',
    kafka_topic_list = 'orders.unified.live.v1.core',
    kafka_group_name = 'clickhouse_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- 成交数据摄入表
CREATE TABLE IF NOT EXISTS trading.fills_stg (
    raw String
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = 'localhost:9092',
    kafka_topic_list = 'fills.live.v1.core',
    kafka_group_name = 'clickhouse_fills',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1;

-- ========================================
-- 2. 核心存储层 (_core tables)
-- ========================================

-- 分钟K线核心表
CREATE TABLE IF NOT EXISTS market.bars_1m_core (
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
COMMENT = '分钟K线数据表';

-- 交易信号核心表
CREATE TABLE IF NOT EXISTS trading.signals_core (
    strategy String COMMENT '策略名称',
    symbol String COMMENT '股票代码',
    timestamp DateTime64(3, 'UTC') COMMENT '信号时间',
    signal_type Enum8('long' = 1, 'short' = 2, 'close' = 3, 'hold' = 4) COMMENT '信号类型',
    signal_strength Decimal(5, 4) COMMENT '信号强度',
    target_position Decimal(5, 4) COMMENT '目标仓位',
    model_version String COMMENT '模型版本',
    features Map(String, Float64) COMMENT '特征值',
    scores Map(String, Float64) COMMENT '各项得分',
    trace_id String COMMENT '追踪ID',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY (toYYYYMM(timestamp), strategy)
ORDER BY (symbol, timestamp, strategy)
TTL timestamp + INTERVAL 30 DAY
COMMENT = '交易信号表';

-- 订单核心表
CREATE TABLE IF NOT EXISTS trading.orders_unified_core (
    client_oid String COMMENT '客户端订单ID',
    broker_oid String COMMENT '券商订单ID',
    symbol String COMMENT '股票代码',
    side Enum8('buy' = 1, 'sell' = 2) COMMENT '买卖方向',
    order_type Enum8('market' = 1, 'limit' = 2, 'stop' = 3, 'stop_limit' = 4) COMMENT '订单类型',
    quantity UInt32 COMMENT '数量',
    price Decimal(10, 2) COMMENT '价格',
    status Enum8('pending' = 1, 'submitted' = 2, 'partial' = 3, 'filled' = 4, 'cancelled' = 5, 'rejected' = 6) COMMENT '状态',
    strategy String COMMENT '策略名称',
    signal_id String COMMENT '信号ID',
    create_time DateTime64(3, 'UTC') COMMENT '创建时间',
    update_time DateTime64(3, 'UTC') COMMENT '更新时间',
    env String COMMENT '环境标识',
    trace_id String COMMENT '追踪ID',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(update_time)
PARTITION BY toYYYYMM(create_time)
ORDER BY (client_oid, create_time)
TTL create_time + INTERVAL 180 DAY
COMMENT = '统一订单表';

-- 成交核心表
CREATE TABLE IF NOT EXISTS trading.fills_core (
    fill_id String COMMENT '成交ID',
    client_oid String COMMENT '客户端订单ID',
    broker_oid String COMMENT '券商订单ID',
    symbol String COMMENT '股票代码',
    side Enum8('buy' = 1, 'sell' = 2) COMMENT '买卖方向',
    fill_price Decimal(10, 2) COMMENT '成交价格',
    fill_quantity UInt32 COMMENT '成交数量',
    commission Decimal(10, 4) COMMENT '手续费',
    fill_time DateTime64(3, 'UTC') COMMENT '成交时间',
    strategy String COMMENT '策略名称',
    env String COMMENT '环境标识',
    trace_id String COMMENT '追踪ID',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(fill_time)
ORDER BY (fill_id, fill_time)
TTL fill_time + INTERVAL 180 DAY
COMMENT = '成交记录表';

-- 持仓快照表
CREATE TABLE IF NOT EXISTS trading.positions_snapshot (
    timestamp DateTime64(3, 'UTC') COMMENT '快照时间',
    symbol String COMMENT '股票代码',
    quantity Int32 COMMENT '持仓数量',
    avg_cost Decimal(10, 2) COMMENT '平均成本',
    market_value Decimal(12, 2) COMMENT '市值',
    unrealized_pnl Decimal(12, 2) COMMENT '未实现盈亏',
    realized_pnl Decimal(12, 2) COMMENT '已实现盈亏',
    strategy String COMMENT '策略名称',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (symbol, timestamp, strategy)
TTL timestamp + INTERVAL 30 DAY
COMMENT = '持仓快照表';

-- 账户快照表
CREATE TABLE IF NOT EXISTS trading.account_snapshot (
    timestamp DateTime64(3, 'UTC') COMMENT '快照时间',
    cash_balance Decimal(12, 2) COMMENT '现金余额',
    total_equity Decimal(12, 2) COMMENT '总权益',
    buying_power Decimal(12, 2) COMMENT '购买力',
    margin_used Decimal(12, 2) COMMENT '已用保证金',
    daily_pnl Decimal(12, 2) COMMENT '日盈亏',
    total_pnl Decimal(12, 2) COMMENT '总盈亏',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(timestamp)
ORDER BY timestamp
TTL timestamp + INTERVAL 90 DAY
COMMENT = '账户快照表';

-- ========================================
-- 3. 物化视图 (Materialized Views)
-- ========================================

-- 从 Kafka 到核心表的物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS market.bars_1m_mv TO market.bars_1m_core AS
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
FROM market.bars_1m_stg
WHERE JSONExtractString(raw, 'env') != 'replay' OR JSONExtractString(raw, 'is_replay') = '0';

-- 信号物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS trading.signals_mv TO trading.signals_core AS
SELECT
    JSONExtractString(raw, 'payload.strategy') AS strategy,
    JSONExtractString(raw, 'payload.symbol') AS symbol,
    parseDateTimeBestEffort(JSONExtractString(raw, 'payload.timestamp')) AS timestamp,
    JSONExtractString(raw, 'payload.signal_type') AS signal_type,
    JSONExtractFloat(raw, 'payload.signal_strength') AS signal_strength,
    JSONExtractFloat(raw, 'payload.target_position') AS target_position,
    JSONExtractString(raw, 'payload.model_version') AS model_version,
    CAST(JSONExtractRaw(raw, 'payload.features') AS Map(String, Float64)) AS features,
    CAST(JSONExtractRaw(raw, 'payload.scores') AS Map(String, Float64)) AS scores,
    JSONExtractString(raw, 'trace_id') AS trace_id,
    JSONExtractString(raw, 'env') AS env,
    now64(3) AS ingest_time
FROM trading.signals_stg;

-- ========================================
-- 4. 聚合表 (Aggregation Tables)
-- ========================================

-- 5分钟K线聚合
CREATE TABLE IF NOT EXISTS market.bars_5m_agg
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp)
AS SELECT
    symbol,
    toStartOfFiveMinutes(timestamp) AS timestamp,
    argMin(open, timestamp) AS open,
    max(high) AS high,
    min(low) AS low,
    argMax(close, timestamp) AS close,
    sum(volume) AS volume,
    sum(volume * vwap) / sum(volume) AS vwap
FROM market.bars_1m_core
GROUP BY symbol, toStartOfFiveMinutes(timestamp);

-- 日线聚合
CREATE TABLE IF NOT EXISTS market.bars_daily_agg
ENGINE = AggregatingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (symbol, date)
AS SELECT
    symbol,
    toDate(timestamp) AS date,
    argMin(open, timestamp) AS open,
    max(high) AS high,
    min(low) AS low,
    argMax(close, timestamp) AS close,
    sum(volume) AS volume,
    sum(volume * vwap) / sum(volume) AS vwap
FROM market.bars_1m_core
GROUP BY symbol, toDate(timestamp);

-- ========================================
-- 5. 索引优化
-- ========================================

-- 为常用查询添加跳数索引
ALTER TABLE market.bars_1m_core ADD INDEX idx_symbol_minmax (symbol) TYPE minmax GRANULARITY 4;
ALTER TABLE trading.signals_core ADD INDEX idx_strategy_bloom (strategy) TYPE bloom_filter() GRANULARITY 4;
ALTER TABLE trading.orders_unified_core ADD INDEX idx_status_set (status) TYPE set(10) GRANULARITY 4;

-- ========================================
-- 6. 字典表 (Dictionaries)
-- ========================================

-- 股票信息字典
CREATE DICTIONARY IF NOT EXISTS market.symbol_info (
    symbol String,
    name String,
    sector String,
    industry String,
    market_cap Float64,
    is_active UInt8
)
PRIMARY KEY symbol
SOURCE(FILE(path '/data/symbol_info.csv' format 'CSV'))
LAYOUT(FLAT())
LIFETIME(MIN 3600 MAX 7200);

-- ========================================
-- 7. 权限和配置
-- ========================================

-- 创建只读用户（用于查询）
-- CREATE USER IF NOT EXISTS 'reader' IDENTIFIED BY 'reader_password';
-- GRANT SELECT ON *.* TO reader;

-- 创建写入用户（用于服务写入）
-- CREATE USER IF NOT EXISTS 'writer' IDENTIFIED BY 'writer_password';
-- GRANT INSERT, SELECT ON *.* TO writer;