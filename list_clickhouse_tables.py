#!/usr/bin/env python3
"""
列出ClickHouse中的所有表
"""
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent))

from clickhouse_driver import Client
import structlog

logger = structlog.get_logger()

def list_tables():
    """列出所有表"""
    try:
        client = Client(
            host='192.168.0.3',
            port=9000,
            user='default',
            password='123456',
            database='trading'
        )
        
        logger.info("🔍 列出ClickHouse中的所有表...")
        
        # 列出所有表
        tables = client.execute("SHOW TABLES")
        
        logger.info(f"📊 找到 {len(tables)} 张表:")
        for table in tables:
            table_name = table[0]
            print(f"  - {table_name}")
            
            # 检查每张表的行数
            try:
                count = client.execute(f"SELECT COUNT(*) FROM {table_name}")
                row_count = count[0][0]
                print(f"    行数: {row_count}")
            except Exception as e:
                print(f"    行数: 查询失败 - {e}")
        
        print()
        
        # 如果有数据表，显示最新数据
        data_tables = [t[0] for t in tables if 'bars' in t[0] or 'signals' in t[0]]
        if data_tables:
            logger.info("🔍 检查数据表的最新数据...")
            for table_name in data_tables:
                try:
                    latest = client.execute(f"""
                        SELECT * FROM {table_name} 
                        ORDER BY toDateTime(JSONExtractString(message, 'event_time')) DESC 
                        LIMIT 1
                    """)
                    if latest:
                        logger.info(f"✅ {table_name} 最新数据: {latest[0]}")
                    else:
                        logger.info(f"⚠️ {table_name}: 无数据")
                except Exception as e:
                    logger.error(f"查询 {table_name} 失败", error=str(e))
        
    except Exception as e:
        logger.error("连接ClickHouse失败", error=str(e))

if __name__ == "__main__":
    list_tables()
