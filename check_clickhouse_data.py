#!/usr/bin/env python3
"""
检查ClickHouse数据写入
"""
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent))

from clickhouse_driver import Client
import structlog

logger = structlog.get_logger()

def check_clickhouse_data():
    """检查ClickHouse数据"""
    try:
        # 连接ClickHouse
        client = Client(
            host='192.168.0.3',
            port=9000,
            user='default',
            password='123456',
            database='trading'
        )
        
        logger.info("🔍 检查ClickHouse数据...")
        
        # 检查市场数据表
        tables_to_check = [
            'bars_1m_stg',
            'bars_1m_core',
            'signals_stg', 
            'signals_core'
        ]
        
        for table in tables_to_check:
            try:
                # 检查表结构
                result = client.execute(f"DESCRIBE {table}")
                logger.info(f"📊 表 {table}", columns=len(result))
                
                # 检查最近数据
                count_result = client.execute(f"SELECT COUNT(*) FROM {table}")
                total_count = count_result[0][0]
                
                if total_count > 0:
                    # 获取最新数据
                    latest = client.execute(f"""
                        SELECT * FROM {table} 
                        ORDER BY event_time DESC 
                        LIMIT 3
                    """)
                    logger.info(f"✅ {table}: {total_count}条记录，最新3条:")
                    for i, row in enumerate(latest):
                        logger.info(f"   {i+1}: {row}")
                else:
                    logger.info(f"⚠️ {table}: 无数据")
                    
            except Exception as e:
                logger.error(f"检查表失败 {table}", error=str(e))
        
        # 检查最近1小时的数据
        logger.info("\n🕐 检查最近数据...")
        recent_bars = client.execute("""
            SELECT COUNT(*) as count, 
                   MIN(event_time) as earliest,
                   MAX(event_time) as latest
            FROM bars_1m_stg 
            WHERE event_time >= now() - INTERVAL 1 HOUR
        """)
        
        if recent_bars and recent_bars[0][0] > 0:
            count, earliest, latest = recent_bars[0]
            logger.info(f"✅ 最近1小时: {count}条市场数据")
            logger.info(f"   时间范围: {earliest} -> {latest}")
        else:
            logger.info("⚠️ 最近1小时无数据")
            
    except Exception as e:
        logger.error("ClickHouse检查失败", error=str(e))

if __name__ == "__main__":
    check_clickhouse_data()
