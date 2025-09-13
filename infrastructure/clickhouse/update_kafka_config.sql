
-- 更新Kafka表配置
-- 注意：这需要删除并重新创建Kafka表

-- 删除现有Kafka表
DROP TABLE IF EXISTS trading.market_bars_1m_stg;
DROP TABLE IF EXISTS trading.signals_stg;
DROP TABLE IF EXISTS trading.orders_stg;
DROP TABLE IF EXISTS trading.fills_stg;

-- 重新创建Kafka表（使用新配置）
CREATE TABLE trading.market_bars_1m_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '192.168.0.3:9094',
    kafka_topic_list = 'trading.market_live.v1',
    kafka_group_name = 'trading_market',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2
COMMENT 'Kafka摄入表：1分钟市场数据（实时行情）';

CREATE TABLE trading.signals_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '192.168.0.3:9094',
    kafka_topic_list = 'signals.live.v1.all',
    kafka_group_name = 'trading_signals',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：交易信号数据（全量）';

CREATE TABLE trading.orders_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '192.168.0.3:9094',
    kafka_topic_list = 'orders.unified.live.v1.core',
    kafka_group_name = 'trading_orders',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：统一订单（核心）';

CREATE TABLE trading.fills_stg (
    raw String COMMENT '原始Kafka消息(JSONEachRow)'
) ENGINE = Kafka()
SETTINGS
    kafka_broker_list = '192.168.0.3:9094',
    kafka_topic_list = 'fills.live.v1.core',
    kafka_group_name = 'trading_fills',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1
COMMENT 'Kafka摄入表：成交数据（核心）';
