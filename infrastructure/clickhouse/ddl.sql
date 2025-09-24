-- ClickHouse DDL for Trading System
-- 数据库和表结构定义

-- 创建数据库
CREATE DATABASE IF NOT EXISTS trading;

-- ========================================
-- 1. Kafka 摄入层 (_stg tables)
-- ========================================

-- 市场数据摄入表
CREATE TABLE IF NOT EXISTS trading.market_bars_1m_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '${KAFKA_BOOTSTRAP_SERVERS}',
    kafka_topic_list = 'trading.market_live.v1',
    kafka_group_name = 'clickhouse_market',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2
COMMENT 'Kafka摄入表：1分钟市场数据（实时行情）';

-- 信号数据摄入表
CREATE TABLE IF NOT EXISTS trading.signals_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '${KAFKA_BOOTSTRAP_SERVERS}',
    kafka_topic_list = 'signals.live.v1.all',
    kafka_group_name = 'clickhouse_signals',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：交易信号数据（全量）';

-- 订单数据摄入表
CREATE TABLE IF NOT EXISTS trading.orders_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '${KAFKA_BOOTSTRAP_SERVERS}',
    kafka_topic_list = 'orders.unified.live.v1.core',
    kafka_group_name = 'clickhouse_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：统一订单（核心）';

-- 成交数据摄入表
CREATE TABLE IF NOT EXISTS trading.fills_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '${KAFKA_BOOTSTRAP_SERVERS}',
    kafka_topic_list = 'fills.live.v1.core',
    kafka_group_name = 'clickhouse_fills',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：成交数据（核心）';

-- ========================================
-- 2. 核心存储层 (_core tables)
-- ========================================

-- 分钟K线核心表
CREATE TABLE IF NOT EXISTS trading.market_bars_1m_core (
    symbol String COMMENT '股票代码',
    timestamp DateTime COMMENT '时间戳',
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

-- 交易信号核心表
CREATE TABLE IF NOT EXISTS trading.signals_core (
    strategy String COMMENT '策略名称',
    symbol String COMMENT '股票代码',
    timestamp DateTime COMMENT '信号时间',
    signal_type Enum8('long' = 1, 'short' = 2, 'close' = 3, 'hold' = 4) COMMENT '信号类型',
    signal_strength Decimal(5, 4) COMMENT '信号强度',
    target_position Decimal(5, 4) COMMENT '目标仓位',
    model_version String COMMENT '模型版本',
    features String COMMENT '特征值（JSON字符串）',
    scores String COMMENT '各项得分（JSON字符串）',
    trace_id String COMMENT '追踪ID',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY (toYYYYMM(timestamp), strategy)
ORDER BY (symbol, timestamp, strategy)
TTL timestamp + INTERVAL 30 DAY
COMMENT '交易信号表';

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
    account_id String COMMENT '账户ID',
    user_id String COMMENT '用户ID',
    create_time DateTime COMMENT '创建时间',
    update_time DateTime COMMENT '更新时间',
    env String COMMENT '环境标识',
    trace_id String COMMENT '追踪ID',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(update_time)
PARTITION BY toYYYYMM(create_time)
ORDER BY (client_oid, create_time)
TTL create_time + INTERVAL 180 DAY
COMMENT '统一订单表';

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
    fill_time DateTime COMMENT '成交时间',
    strategy String COMMENT '策略名称',
    account_id String COMMENT '账户ID',
    user_id String COMMENT '用户ID',
    env String COMMENT '环境标识',
    trace_id String COMMENT '追踪ID',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(fill_time)
ORDER BY (fill_id, fill_time)
TTL fill_time + INTERVAL 180 DAY
COMMENT '成交记录表';

-- 持仓快照表
CREATE TABLE IF NOT EXISTS trading.positions_snapshot (
    timestamp DateTime COMMENT '快照时间',
    symbol String COMMENT '股票代码',
    quantity Int32 COMMENT '持仓数量',
    avg_cost Decimal(10, 2) COMMENT '平均成本',
    market_value Decimal(12, 2) COMMENT '市值',
    unrealized_pnl Decimal(12, 2) COMMENT '未实现盈亏',
    realized_pnl Decimal(12, 2) COMMENT '已实现盈亏',
    strategy String COMMENT '策略名称',
    account_id String COMMENT '账户ID',
    user_id String COMMENT '用户ID',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (symbol, timestamp, strategy)
TTL timestamp + INTERVAL 30 DAY
COMMENT '持仓快照表';

-- 账户快照表
CREATE TABLE IF NOT EXISTS trading.account_snapshot (
    timestamp DateTime COMMENT '快照时间',
    cash_balance Decimal(12, 2) COMMENT '现金余额',
    total_equity Decimal(12, 2) COMMENT '总权益',
    buying_power Decimal(12, 2) COMMENT '购买力',
    margin_used Decimal(12, 2) COMMENT '已用保证金',
    daily_pnl Decimal(12, 2) COMMENT '日盈亏',
    total_pnl Decimal(12, 2) COMMENT '总盈亏',
    account_id String COMMENT '账户ID',
    user_id String COMMENT '用户ID',
    env String COMMENT '环境标识',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(timestamp)
ORDER BY timestamp
TTL timestamp + INTERVAL 90 DAY
COMMENT '账户快照表';

-- 系统状态表
CREATE TABLE IF NOT EXISTS trading.system_state (
    timestamp DateTime COMMENT '记录时间',
    env String COMMENT '环境标识',
    account_id String COMMENT '账户ID',
    trading_disabled UInt8 COMMENT '交易是否禁用 (0=启用, 1=禁用)',
    disabled_reason String COMMENT '禁用原因',
    disabled_by String COMMENT '禁用操作者',
    disabled_time DateTime COMMENT '禁用时间',
    ingest_time DateTime64(3) DEFAULT now64(3) COMMENT '摄入时间'
) ENGINE = ReplacingMergeTree(ingest_time)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (env, account_id, timestamp)
TTL timestamp + INTERVAL 90 DAY
COMMENT '系统状态表 - 记录交易开关等系统状态';

-- ========================================
-- 3. 物化视图 (Materialized Views)
-- ========================================

-- 从 Kafka 到核心表的物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS trading.market_bars_1m_mv TO trading.market_bars_1m_core AS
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
FROM trading.market_bars_1m_stg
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
    JSONExtractRaw(raw, 'payload.features') AS features,
    JSONExtractRaw(raw, 'payload.scores') AS scores,
    JSONExtractString(raw, 'trace_id') AS trace_id,
    JSONExtractString(raw, 'env') AS env,
    now64(3) AS ingest_time
FROM trading.signals_stg;

-- 订单物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS trading.orders_unified_mv TO trading.orders_unified_core AS
WITH
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'payload.create_time'), 3) AS payload_create_time,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'payload.update_time'), 3) AS payload_update_time,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'event_time'), 3) AS envelope_event_time
SELECT
    coalesce(JSONExtractString(raw, 'payload.client_oid'), '') AS client_oid,
    coalesce(JSONExtractString(raw, 'payload.broker_oid'), '') AS broker_oid,
    coalesce(JSONExtractString(raw, 'payload.symbol'), '') AS symbol,
    lowerUTF8(coalesce(JSONExtractString(raw, 'payload.side'), '')) AS side,
    lowerUTF8(coalesce(JSONExtractString(raw, 'payload.order_type'), '')) AS order_type,
    toUInt32(ifNull(JSONExtractUInt(raw, 'payload.quantity'), 0)) AS quantity,
    toDecimal32(ifNull(JSONExtractFloat(raw, 'payload.price'), 0.0), 2) AS price,
    lowerUTF8(coalesce(JSONExtractString(raw, 'payload.status'), 'pending')) AS status,
    coalesce(JSONExtractString(raw, 'payload.strategy'), 'default') AS strategy,
    coalesce(JSONExtractString(raw, 'payload.signal_id'), '') AS signal_id,
    coalesce(JSONExtractString(raw, 'payload.account_id'), '') AS account_id,
    coalesce(JSONExtractString(raw, 'payload.user_id'), '') AS user_id,
    coalesce(payload_create_time, envelope_event_time, now64(3)) AS create_time,
    coalesce(payload_update_time, payload_create_time, envelope_event_time, now64(3)) AS update_time,
    coalesce(JSONExtractString(raw, 'env'), '') AS env,
    coalesce(JSONExtractString(raw, 'trace_id'), '') AS trace_id
FROM trading.orders_stg
WHERE
    coalesce(JSONExtractString(raw, 'payload.client_oid'), '') != ''
    AND ifNull(JSONExtractBool(raw, 'is_replay'), 0) = 0;

-- 成交物化视图
CREATE MATERIALIZED VIEW IF NOT EXISTS trading.fills_mv TO trading.fills_core AS
WITH
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'payload.fill_time'), 3) AS payload_fill_time,
    parseDateTime64BestEffortOrNull(JSONExtractString(raw, 'event_time'), 3) AS envelope_event_time,
    coalesce(
        JSONExtractString(raw, 'payload.fill_id'),
        concat(
            'fill_',
            coalesce(JSONExtractString(raw, 'payload.client_oid'), ''),
            '_',
            formatDateTime(coalesce(payload_fill_time, envelope_event_time, now64(3)), '%Y%m%d%H%M%S%f')
        )
    ) AS computed_fill_id
SELECT
    computed_fill_id AS fill_id,
    coalesce(JSONExtractString(raw, 'payload.client_oid'), '') AS client_oid,
    coalesce(JSONExtractString(raw, 'payload.broker_oid'), '') AS broker_oid,
    coalesce(JSONExtractString(raw, 'payload.symbol'), '') AS symbol,
    lowerUTF8(coalesce(JSONExtractString(raw, 'payload.side'), '')) AS side,
    toDecimal32(ifNull(JSONExtractFloat(raw, 'payload.fill_price'), 0.0), 2) AS fill_price,
    toUInt32(ifNull(JSONExtractUInt(raw, 'payload.fill_quantity'), 0)) AS fill_quantity,
    toDecimal32(ifNull(JSONExtractFloat(raw, 'payload.commission'), 0.0), 4) AS commission,
    coalesce(payload_fill_time, envelope_event_time, now64(3)) AS fill_time,
    coalesce(JSONExtractString(raw, 'payload.strategy'), 'default') AS strategy,
    coalesce(JSONExtractString(raw, 'payload.account_id'), '') AS account_id,
    coalesce(JSONExtractString(raw, 'payload.user_id'), '') AS user_id,
    coalesce(JSONExtractString(raw, 'env'), '') AS env,
    coalesce(JSONExtractString(raw, 'trace_id'), '') AS trace_id
FROM trading.fills_stg
WHERE
    coalesce(JSONExtractString(raw, 'payload.client_oid'), '') != ''
    AND ifNull(JSONExtractBool(raw, 'is_replay'), 0) = 0;

-- ========================================
-- 4. 聚合表 (Aggregation Tables)
-- ========================================

-- ========================================
-- 4.1 VWAP分步计算中间表 (方案2)
-- ========================================

-- 5分钟VWAP中间计算表
CREATE TABLE IF NOT EXISTS trading.market_bars_5m_vwap_intermediate (
    symbol String COMMENT '股票代码',
    timestamp DateTime64(3, 'UTC') COMMENT '5分钟起始时间',
    volume_sum UInt64 COMMENT '成交量合计',
    vwap_volume_sum Decimal(18, 6) COMMENT 'VWAP*Volume累计值',
    trades_count_sum UInt32 COMMENT '成交笔数合计'
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp)
COMMENT '5分钟VWAP中间计算表';

-- 日线VWAP中间计算表
CREATE TABLE IF NOT EXISTS trading.market_bars_daily_vwap_intermediate (
    symbol String COMMENT '股票代码',
    date Date COMMENT '交易日',
    volume_sum UInt64 COMMENT '成交量合计',
    vwap_volume_sum Decimal(18, 6) COMMENT 'VWAP*Volume累计值',
    trades_count_sum UInt32 COMMENT '成交笔数合计'
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (symbol, date)
COMMENT '日线VWAP中间计算表';

-- 5分钟K线聚合
CREATE TABLE IF NOT EXISTS trading.market_bars_5m_agg (
    symbol String COMMENT '股票代码',
    timestamp DateTime64(3, 'UTC') COMMENT '5分钟起始时间',
    open Decimal(10, 2) COMMENT '5分钟开盘价',
    high Decimal(10, 2) COMMENT '5分钟最高价',
    low Decimal(10, 2) COMMENT '5分钟最低价',
    close Decimal(10, 2) COMMENT '5分钟收盘价',
    volume UInt64 COMMENT '5分钟成交量合计',
    vwap Decimal(12, 6) COMMENT '5分钟VWAP（通过中间表计算）',
    trades_count UInt32 COMMENT '5分钟成交笔数合计'
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(timestamp)
ORDER BY (symbol, timestamp)
COMMENT '5分钟K线聚合';

-- 日线聚合
CREATE TABLE IF NOT EXISTS trading.market_bars_daily_agg (
    symbol String COMMENT '股票代码',
    date Date COMMENT '交易日',
    open Decimal(10, 2) COMMENT '日线开盘价',
    high Decimal(10, 2) COMMENT '日线最高价',
    low Decimal(10, 2) COMMENT '日线最低价',
    close Decimal(10, 2) COMMENT '日线收盘价',
    volume UInt64 COMMENT '日成交量合计',
    vwap Decimal(12, 6) COMMENT '日线VWAP（通过中间表计算）',
    trades_count UInt32 COMMENT '日成交笔数合计'
)
ENGINE = ReplacingMergeTree()
PARTITION BY toYYYYMM(date)
ORDER BY (symbol, date)
COMMENT '日线聚合';

-- ========================================
-- 5. 索引优化
-- ========================================

-- 为常用查询添加跳数索引
ALTER TABLE trading.market_bars_1m_core ADD INDEX IF NOT EXISTS idx_symbol_minmax (symbol) TYPE minmax GRANULARITY 4;
ALTER TABLE trading.signals_core ADD INDEX IF NOT EXISTS idx_strategy_bloom (strategy) TYPE bloom_filter() GRANULARITY 4;
ALTER TABLE trading.orders_unified_core ADD INDEX IF NOT EXISTS idx_status_set (status) TYPE set(10) GRANULARITY 4;

-- ========================================
-- 6. 字典表 (Dictionaries)
-- ========================================

-- 股票信息字典
CREATE DICTIONARY IF NOT EXISTS trading.market_symbol_info (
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

-- ========================================

-- 第一步：只计算VWAP中间值，不做其他聚合
CREATE MATERIALIZED VIEW IF NOT EXISTS trading.market_bars_5m_vwap_mv TO trading.market_bars_5m_vwap_intermediate AS
WITH 
    grouped_data AS (
        SELECT
            symbol,
            toStartOfInterval(timestamp, INTERVAL 5 MINUTE) AS time_bucket,
            sum(volume) AS volume_sum,
            sum(vwap * volume) AS vwap_volume_sum,
            sum(trades_count) AS trades_count_sum
        FROM trading.market_bars_1m_core
        GROUP BY symbol, time_bucket
    )
SELECT
    symbol,
    time_bucket AS timestamp,
    volume_sum,
    vwap_volume_sum,
    trades_count_sum
FROM grouped_data;

CREATE MATERIALIZED VIEW IF NOT EXISTS trading.market_bars_daily_vwap_mv TO trading.market_bars_daily_vwap_intermediate AS
SELECT
    symbol,
    toDate(timestamp) AS date,
    sum(volume) AS volume_sum,
    sum(vwap * volume) AS vwap_volume_sum,
    sum(trades_count) AS trades_count_sum
FROM trading.market_bars_1m_core
GROUP BY symbol, toDate(timestamp);

-- 注意：最终的5分钟和日线聚合表需要通过应用层逻辑或定时任务填充
-- 应用层可以通过以下逻辑计算正确的VWAP：
-- 1. 从 market_bars_5m_vwap_intermediate 获取 vwap_volume_sum 和 volume_sum
-- 2. 计算 vwap = vwap_volume_sum / volume_sum
-- 3. 从 market_bars_1m_core 聚合 OHLC 数据
-- 4. 插入到 market_bars_5m_agg 表中

-- ========================================
-- 9. 风控视图
-- ========================================

CREATE OR REPLACE VIEW trading.risk_intraday_drawdown AS
WITH snapshots AS (
    SELECT
        timestamp AS ts,
        env,
        toFloat64(total_equity) AS equity
    FROM trading.account_snapshot
    WHERE toDate(timestamp) = today()
),
peaks AS (
    SELECT
        ts,
        env,
        equity,
        max(equity) OVER (
            PARTITION BY env
            ORDER BY ts
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS peak
    FROM snapshots
)
SELECT
    ts,
    env,
    IF(peak > 0, (peak - equity) / peak, 0.0) AS drawdown
FROM peaks;

CREATE OR REPLACE VIEW trading.risk_symbol_concentration AS
WITH equity AS (
    SELECT
        env,
        anyLast(toFloat64(total_equity)) AS equity
    FROM trading.account_snapshot
    GROUP BY env
),
latest_positions AS (
    SELECT
        env,
        symbol,
        argMax(strategy, timestamp) AS strategy,
        argMax(toFloat64(market_value), timestamp) AS market_value
    FROM trading.positions_snapshot
    GROUP BY env, symbol
)
SELECT
    p.env,
    p.symbol,
    dictGetStringOrDefault('trading.market_symbol_info', 'sector', p.symbol, 'Unknown') AS sector,
    ifNull(ifNull(p.market_value, 0.0) / nullIf(e.equity, 0.0), 0.0) AS ratio
FROM latest_positions AS p
    ANY LEFT JOIN equity AS e USING (env)
WHERE ifNull(p.market_value, 0.0) > 0;

-- ========================================
-- 10. 查询示例 (方案2分步计算)
-- ========================================

-- 查询5分钟VWAP中间计算数据
-- SELECT 
--     symbol,
--     timestamp,
--     volume_sum,
--     vwap_volume_sum,
--     vwap_volume_sum / volume_sum AS calculated_vwap,
--     trades_count_sum
-- FROM trading.market_bars_5m_vwap_intermediate
-- WHERE symbol = 'AAPL' AND timestamp >= '2025-01-01'
-- ORDER BY timestamp;

-- 应用层VWAP计算示例 (插入到最终聚合表)
-- INSERT INTO trading.market_bars_5m_agg
-- SELECT 
--     bars.symbol,
--     toStartOfInterval(bars.timestamp, INTERVAL 5 MINUTE) AS timestamp,
--     argMin(bars.open, bars.timestamp) AS open,
--     max(bars.high) AS high,
--     min(bars.low) AS low,
--     argMax(bars.close, bars.timestamp) AS close,
--     vwap_data.volume_sum AS volume,
--     vwap_data.vwap_volume_sum / vwap_data.volume_sum AS vwap,
--     vwap_data.trades_count_sum AS trades_count
-- FROM trading.market_bars_1m_core AS bars
-- JOIN trading.market_bars_5m_vwap_intermediate AS vwap_data 
--     ON bars.symbol = vwap_data.symbol 
--     AND toStartOfInterval(bars.timestamp, INTERVAL 5 MINUTE) = vwap_data.timestamp
-- WHERE bars.timestamp >= '2025-01-01'
-- GROUP BY bars.symbol, toStartOfInterval(bars.timestamp, INTERVAL 5 MINUTE), 
--          vwap_data.volume_sum, vwap_data.vwap_volume_sum, vwap_data.trades_count_sum
-- ORDER BY bars.symbol, timestamp;

-- 正确的VWAP计算公式：sum(vwap * volume) / sum(volume)
-- 方案2通过中间表避免了ClickHouse嵌套聚合函数的限制