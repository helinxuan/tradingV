#!/usr/bin/env python3
"""
数据库和Kafka重置脚本 - 简化版
直接删除所有数据库表和Kafka主题，无需确认
"""

import sys
import time
from pathlib import Path
from typing import List, Dict, Any
import structlog

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

# 项目内部导入
from configs.base import TradingConfig  # noqa: E402
from infrastructure.clickhouse.client import create_client  # noqa: E402

logger = structlog.get_logger()

try:
    from kafka.admin import KafkaAdminClient
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False
    logger.warning("Kafka admin client not available, will skip Kafka operations")


class DatabaseResetManager:
    """数据库重置管理器"""
    
    def __init__(self, env: str = "dev"):
        self.env = env
        
        # 加载配置
        self.config = TradingConfig.load()
        self.config.env.env = env
        
        # 创建ClickHouse客户端
        self.ch_client = create_client(
            host=self.config.env.clickhouse_host,
            port=self.config.env.clickhouse_http_port,
            database=self.config.env.clickhouse_database,
            username=self.config.env.clickhouse_user,
            password=self.config.env.clickhouse_password,
        )
        
        # 创建连接到默认数据库的客户端（用于创建数据库）
        self.ch_client_default = create_client(
            host=self.config.env.clickhouse_host,
            port=self.config.env.clickhouse_http_port,
            database="default",  # 连接到默认数据库
            username=self.config.env.clickhouse_user,
            password=self.config.env.clickhouse_password,
        )
        
        # Kafka管理客户端
        self.kafka_admin = None
        if KAFKA_AVAILABLE:
            try:
                self.kafka_admin = KafkaAdminClient(
                    bootstrap_servers=self.config.env.kafka_bootstrap_servers.split(','),
                    client_id='database_reset_manager'
                )
            except Exception as e:
                logger.warning("无法连接Kafka，将跳过Kafka操作", error=str(e))
        
        # DDL文件路径
        self.ddl_file = project_root / "infrastructure" / "clickhouse" / "ddl.sql"
        
        logger.info("数据库重置管理器初始化完成", env=env)
    
    def get_all_tables(self) -> List[Dict[str, Any]]:
        """获取数据库中所有表和视图"""
        try:
            tables_query = f"""
            SELECT name, engine
            FROM system.tables 
            WHERE database = '{self.config.env.clickhouse_database}'
            AND engine NOT IN ('SystemLog', 'SystemNumbers', 'SystemOne')
            ORDER BY 
                CASE 
                    WHEN engine LIKE '%MaterializedView%' THEN 1
                    WHEN engine LIKE '%View%' THEN 2
                    WHEN engine = 'Kafka' THEN 3
                    ELSE 4
                END,
                name
            """
            
            result = self.ch_client.execute(tables_query)
            
            tables = []
            for row in result:
                tables.append({
                    'name': row[0],
                    'engine': row[1]
                })
            
            return tables
            
        except Exception as e:
            logger.error("获取表列表失败", error=str(e))
            return []
    
    def drop_all_tables(self, tables: List[Dict[str, Any]]) -> bool:
        """删除所有表和视图"""
        if not tables:
            logger.info("没有需要删除的表")
            return True
            
        logger.info("开始删除所有表和视图", total_count=len(tables))
        
        # 先删除所有表和视图，不管错误
        for table in tables:
            table_name = table['name']
            table_engine = table['engine']
            
            try:
                # 根据引擎类型选择删除命令
                if 'MaterializedView' in table_engine:
                    drop_sql = f"DROP VIEW IF EXISTS {self.config.env.clickhouse_database}.{table_name}"
                elif 'View' in table_engine:
                    drop_sql = f"DROP VIEW IF EXISTS {self.config.env.clickhouse_database}.{table_name}"
                elif table_engine == 'Dictionary':
                    drop_sql = f"DROP DICTIONARY IF EXISTS {self.config.env.clickhouse_database}.{table_name}"
                else:
                    drop_sql = f"DROP TABLE IF EXISTS {self.config.env.clickhouse_database}.{table_name}"
                
                logger.info("删除", name=table_name, engine=table_engine)
                self.ch_client.execute(drop_sql)
                
            except Exception as e:
                logger.warning("删除失败，继续", name=table_name, error=str(e))
        
        # 删除整个数据库，确保彻底清理
        try:
            logger.info("删除整个数据库")
            drop_db_sql = f"DROP DATABASE IF EXISTS {self.config.env.clickhouse_database}"
            self.ch_client.execute(drop_db_sql)
            time.sleep(1)  # 等待删除完成
        except Exception as e:
            logger.warning("删除数据库失败", error=str(e))
        
        logger.info("表删除完成")
        return True
    
    def get_kafka_topics(self) -> List[str]:
        """获取Kafka中的交易相关主题"""
        if not self.kafka_admin:
            return []
        
        try:
            metadata = self.kafka_admin.list_topics()
            # metadata 可能是不同的格式，尝试不同的访问方式
            if hasattr(metadata, 'topics'):
                all_topics = list(metadata.topics.keys())
            else:
                all_topics = list(metadata)
            
            # 过滤出交易相关的主题
            trading_topics = []
            for topic in all_topics:
                if any(pattern in topic for pattern in ['trading.', 'signals.', 'orders.', 'fills.']):
                    if self.env in topic:
                        trading_topics.append(topic)
            
            return trading_topics
            
        except Exception as e:
            logger.error("获取Kafka主题列表失败", error=str(e))
            return []
    
    def get_kafka_consumer_groups(self) -> List[str]:
        """获取Kafka中的交易相关消费者组"""
        if not self.kafka_admin:
            return []
        
        try:
            group_metadata = self.kafka_admin.list_consumer_groups()
            all_groups = [group[0] for group in group_metadata]  # group_metadata is list of tuples
            
            trading_groups = []
            for group in all_groups:
                if group.startswith(self.config.env.kafka_group_id_prefix):
                    trading_groups.append(group)
            
            return trading_groups
            
        except Exception as e:
            logger.error("获取Kafka消费者组列表失败", error=str(e))
            return []
    
    def delete_kafka_topics(self, topics: List[str]) -> bool:
        """删除Kafka主题"""
        if not self.kafka_admin or not topics:
            return True
        
        logger.info("删除Kafka主题", topics=topics)
        
        try:
            delete_result = self.kafka_admin.delete_topics(topics, timeout_ms=30000)
            
            for topic, future in delete_result.topic_error_codes.items():
                try:
                    future.result()
                    logger.info("主题删除成功", topic=topic)
                except Exception as e:
                    logger.error("主题删除失败", topic=topic, error=str(e))
            
            return True
            
        except Exception as e:
            logger.error("删除Kafka主题失败", error=str(e))
            return False
    
    def reset_kafka_consumer_groups(self, groups: List[str]) -> bool:
        """重置Kafka消费者组"""
        if not self.kafka_admin or not groups:
            return True
        
        logger.info("重置Kafka消费者组", groups=groups)
        
        for group in groups:
            try:
                # 不同版本的kafka-python API可能不同
                try:
                    self.kafka_admin.delete_consumer_groups([group])
                except TypeError:
                    # 旧版本API
                    self.kafka_admin.delete_consumer_groups(group_ids=[group])
                logger.info("消费者组重置成功", group=group)
            except Exception as e:
                logger.warning("消费者组重置失败", group=group, error=str(e))
        
        return True
    
    def execute_ddl_file(self) -> bool:
        """执行DDL文件重新创建表结构"""
        if not self.ddl_file.exists():
            logger.error("DDL文件不存在", path=str(self.ddl_file))
            return False
        
        try:
            logger.info("执行DDL文件", path=str(self.ddl_file))
            
            with open(self.ddl_file, 'r', encoding='utf-8') as f:
                ddl_content = f.read()
            
            # 替换环境变量
            ddl_content = ddl_content.replace(
                '${KAFKA_BOOTSTRAP_SERVERS}', 
                self.config.env.kafka_bootstrap_servers
            )
            
            # 按分号分割SQL语句
            statements = [stmt.strip() for stmt in ddl_content.split(';') if stmt.strip()]
            
            for statement in statements:
                if statement.startswith('--') or not statement:
                    continue
                
                try:
                    self.ch_client.execute(statement)
                except Exception as e:
                    # 忽略索引已存在等常见错误
                    if any(err_msg in str(e).lower() for err_msg in [
                        'already exists', 'unknown table', 'illegal_column'
                    ]):
                        logger.debug("跳过DDL语句", error=str(e))
                    else:
                        logger.warning("DDL语句执行失败", error=str(e))
            
            logger.info("DDL文件执行完成")
            return True
            
        except Exception as e:
            logger.error("执行DDL文件失败", error=str(e))
            return False
    
    def reset_all(self) -> bool:
        """执行完整重置"""
        logger.info("=" * 50)
        logger.info("开始重置", env=self.env)
        logger.info("=" * 50)
        
        try:
            # 1. 连接数据库
            logger.info("连接数据库")
            try:
                self.ch_client.connect()
            except Exception as e:
                # 如果目标数据库不存在，先连接默认数据库
                logger.warning("连接目标数据库失败，使用默认数据库", error=str(e))
                self.ch_client_default.connect()
                
                # 先创建数据库
                logger.info("创建数据库")
                create_db_sql = f"CREATE DATABASE IF NOT EXISTS {self.config.env.clickhouse_database}"
                self.ch_client_default.execute(create_db_sql)
                
                # 重新连接目标数据库
                self.ch_client.connect()
            
            # 2. 获取并删除所有表
            logger.info("获取表列表")
            existing_tables = self.get_all_tables()
            logger.info("删除所有表", count=len(existing_tables))
            self.drop_all_tables(existing_tables)
            
            # 3. 处理Kafka
            if self.kafka_admin:
                logger.info("获取Kafka资源")
                kafka_topics = self.get_kafka_topics()
                kafka_groups = self.get_kafka_consumer_groups()
                
                if kafka_topics:
                    logger.info("删除Kafka主题", count=len(kafka_topics))
                    self.delete_kafka_topics(kafka_topics)
                
                if kafka_groups:
                    logger.info("重置消费者组", count=len(kafka_groups))
                    self.reset_kafka_consumer_groups(kafka_groups)
            
            # 4. 重新连接并创建数据库
            logger.info("重新连接数据库")
            try:
                self.ch_client.disconnect()
            except Exception:
                pass
            
            time.sleep(1)
            self.ch_client_default.connect()
            
            logger.info("创建数据库")
            create_db_sql = f"CREATE DATABASE IF NOT EXISTS {self.config.env.clickhouse_database}"
            self.ch_client_default.execute(create_db_sql)
            
            # 连接到新创建的数据库
            self.ch_client.connect()
            
            # 5. 重新创建表结构
            logger.info("重新创建表结构")
            self.execute_ddl_file()
            
            logger.info("=" * 50)
            logger.info("重置完成！")
            logger.info("=" * 50)
            
            return True
            
        except Exception as e:
            logger.error("重置失败", error=str(e))
            return False
        
        finally:
            try:
                self.ch_client.disconnect()
            except Exception:
                pass
            try:
                self.ch_client_default.disconnect()
            except Exception:
                pass


def main():
    """主函数"""
    import argparse
    
    parser = argparse.ArgumentParser(description="数据库和Kafka重置脚本")
    parser.add_argument("--env", choices=["dev", "paper", "live"], default="dev", help="环境")
    
    args = parser.parse_args()
    
    # 配置日志
    import logging
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')
    
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.dev.ConsoleRenderer()
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    # 执行重置
    reset_manager = DatabaseResetManager(env=args.env)
    
    try:
        if reset_manager.reset_all():
            print(f"\n✅ 环境 '{args.env}' 重置成功！")
        else:
            print(f"\n❌ 环境 '{args.env}' 重置失败")
            sys.exit(1)
    except KeyboardInterrupt:
        print("\n操作被中断")
        sys.exit(1)
    except Exception as e:
        logger.error("脚本执行失败", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()