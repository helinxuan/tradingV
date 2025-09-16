#!/usr/bin/env python3
"""
美股分钟级实盘交易系统 - 初始化脚本

功能：
1. 检查环境依赖
2. 创建 Kafka Topics
3. 初始化 ClickHouse 数据库
4. 配置文件生成
5. 服务健康检查
"""

import os
import sys
import subprocess
import argparse
import json
import time
from pathlib import Path
from typing import Dict, List, Optional
import yaml
from configs.base import EnvConfig
import structlog

logger = structlog.get_logger()


class SystemInitializer:
    """系统初始化器"""
    
    def __init__(self, env: str = "dev", regen_config: bool = False):
        self.env = env
        self.project_root = Path(__file__).parent
        self.regen_config = regen_config
        self.config = self._load_config()
        
        logger.info(f"Initializing trading system for environment: {env}")
    
    def _load_config(self) -> Dict:
        """加载配置"""
        config_file = self.project_root / "configs" / f"{self.env}.yaml"
        
        # 如果需要强制重建，或环境配置不存在，创建默认配置
        if self.regen_config or not config_file.exists():
            self._create_default_config(config_file)
        
        with open(config_file, 'r', encoding='utf-8') as f:
            return yaml.safe_load(f)
    
    def _create_default_config(self, config_file: Path):
        """创建默认配置"""
        config_file.parent.mkdir(parents=True, exist_ok=True)
        
        env_defaults = EnvConfig()
        default_config = {
            "env": self.env,
            "kafka": {
                "bootstrap_servers": env_defaults.kafka_bootstrap_servers,
                "group_id_prefix": env_defaults.kafka_group_id_prefix,
                "security_protocol": "SASL_PLAINTEXT",
                "sasl_mechanism": "SCRAM-SHA-256", 
                "sasl_username": "admin",
                "sasl_password": "admin123456"
            },
            "clickhouse": {
                "host": env_defaults.clickhouse_host,
                "port": env_defaults.clickhouse_port,
                "database": env_defaults.clickhouse_database,
                "user": env_defaults.clickhouse_user,
                "password": env_defaults.clickhouse_password
            },
            "tiger": {
                "app_key": "",
                "app_secret": "",
                "private_key_path": "",
                "account": "",
                "sandbox": self.env != "live"
            },
            "services": {
                "clock": {"enabled": True, "port": 8001},
                "tiger_collector": {"enabled": True, "port": 8002},
                "qlib_online": {"enabled": True, "port": 8003},
                "decision_engine": {"enabled": True, "port": 8004},
                "tiger_adapter": {"enabled": True, "port": 8005}
            }
        }
        
        with open(config_file, 'w', encoding='utf-8') as f:
            yaml.dump(default_config, f, default_flow_style=False)
        
        logger.info(f"Created default config: {config_file}")
    
    def check_dependencies(self) -> bool:
        """跳过系统依赖检查（远端基础设施场景）"""
        logger.info("Skipping dependency checks (using remote infrastructure)...")
        return True
    
    def create_kafka_topics(self) -> bool:
        """创建 Kafka Topics"""
        logger.info("Creating Kafka topics...")
        
        try:
            # 函数内懒加载，避免未安装时报错
            from kafka.admin import KafkaAdminClient, NewTopic
            from kafka.errors import TopicAlreadyExistsError
            logger.info(f"连接 Kafka: {self.config['kafka']['bootstrap_servers']}")
            
            admin_client = KafkaAdminClient(
                bootstrap_servers=self.config['kafka']['bootstrap_servers'],
                security_protocol=self.config['kafka']['security_protocol'],
                sasl_mechanism=self.config['kafka']['sasl_mechanism'],
                sasl_plain_username=self.config['kafka']['sasl_username'],
                sasl_plain_password=self.config['kafka']['sasl_password']
            )
            
            # Topic 配置
            topics_config = [
                ("clock.v1", 1, 1),  # (name, partitions, replication)
                (f"market.{self.env}.v1", 4, 1),
                (f"features.{self.env}.v1", 2, 1),
                (f"signals.{self.env}.v1.all", 2, 1),
                (f"orders.unified.{self.env}.v1.core", 2, 1),
                (f"fills.{self.env}.v1.core", 2, 1),
                (f"positions.{self.env}.v1.core", 1, 1),
                (f"account.{self.env}.v1.core", 1, 1),
                ("admin.v1", 1, 1),
                ("monitor.v1", 1, 1),
                (f"dlq.v1.all", 1, 1)
            ]
            
            topics = []
            for name, partitions, replication in topics_config:
                topics.append(NewTopic(
                    name=name,
                    num_partitions=partitions,
                    replication_factor=replication
                ))
            
            # 创建 Topics
            try:
                admin_client.create_topics(new_topics=topics, validate_only=False)
                logger.info(f"✅ Created {len(topics)} Kafka topics")
            except TopicAlreadyExistsError:
                logger.info("✅ Kafka topics already exist")
            
            admin_client.close()
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to create Kafka topics: {e}")
            return False
    
    def init_clickhouse(self) -> bool:
        """初始化 ClickHouse 数据库"""
        logger.info("Initializing ClickHouse database...")
        
        try:
            # 使用HTTP接口连接ClickHouse（更稳定）
            import requests
            from dotenv import load_dotenv
            import os
            
            # 加载环境变量
            load_dotenv()
            
            # 使用.env文件中的配置（优先级更高）
            ch_host = os.getenv('TRADING_CLICKHOUSE_HOST') or self.config['clickhouse']['host']
            ch_port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8124')  # 使用HTTP端口
            ch_user = os.getenv('TRADING_CLICKHOUSE_USER') or self.config['clickhouse']['user']
            ch_password = os.getenv('TRADING_CLICKHOUSE_PASSWORD') or self.config['clickhouse']['password']
            
            base_url = f"http://{ch_host}:{ch_port}"
            auth = (ch_user, ch_password)
            
            def execute_sql(sql):
                response = requests.post(base_url, 
                                       data=sql, 
                                       auth=auth,
                                       timeout=30)
                return response
            
            # 测试连接
            response = execute_sql('SELECT version()')
            if response.status_code != 200:
                raise Exception(f"ClickHouse连接失败: {response.text}")
                
            logger.info(f"✅ ClickHouse连接成功 (HTTP {ch_host}:{ch_port}), 版本: {response.text.strip()}")
            
            # 创建trading数据库
            database = self.config['clickhouse']['database']
            response = execute_sql(f"CREATE DATABASE IF NOT EXISTS {database}")
            if response.status_code == 200:
                logger.info(f"✅ Database {database} created/verified")
            else:
                logger.error(f"❌ Failed to create database {database}: {response.text}")
                return False

            # 读取DDL文件并替换占位符
            ddl_file = self.project_root / "infrastructure" / "clickhouse" / "ddl.sql"
            
            if not ddl_file.exists():
                logger.error(f"❌ DDL file not found: {ddl_file}")
                return False

            with open(ddl_file, 'r', encoding='utf-8') as f:
                ddl_content = f.read()

            # 替换DDL中的环境变量占位符
            kafka_bootstrap = os.getenv('TRADING_KAFKA_BOOTSTRAP_SERVERS') or self.config['kafka']['bootstrap_servers']
            ddl_content = ddl_content.replace('${KAFKA_BOOTSTRAP_SERVERS}', kafka_bootstrap)
            
            # 解析DDL语句
            import re
            statements = []
            # 先去除注释行
            lines = []
            for line in ddl_content.split('\n'):
                line = line.strip()
                if line and not line.startswith('--'):
                    lines.append(line)
            
            clean_content = ' '.join(lines)
            
            # 按分号分割语句
            for stmt in clean_content.split(';'):
                stmt = stmt.strip()
                if stmt and len(stmt) > 20 and ('CREATE' in stmt.upper() or 'ALTER' in stmt.upper()):
                    statements.append(stmt + ';')
            
            logger.info(f"执行 {len(statements)} 条DDL语句...")
            
            success_count = 0
            for i, statement in enumerate(statements, 1):
                try:
                    response = execute_sql(statement)
                    if response.status_code == 200:
                        logger.debug(f"✅ Executed statement {i}/{len(statements)}")
                        success_count += 1
                    else:
                        error_msg = response.text
                        if "already exists" in error_msg.lower():
                            logger.debug(f"✅ Object already exists (statement {i})")
                            success_count += 1
                        else:
                            logger.warning(f"⚠️ Statement {i} failed: {error_msg[:100]}")
                except Exception as e:
                    logger.warning(f"⚠️ Statement {i} exception: {str(e)[:100]}")
            
            logger.info(f"✅ ClickHouse database initialized ({success_count}/{len(statements)} successful)")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to initialize ClickHouse: {e}")
            return False
    
    def create_directories(self):
        """创建必要的目录"""
        directories = [
            "logs",
            "data",
            "models",
            "models/momentum",
            "models/momentum/versions",
            "configs",
            "scripts"
        ]
        
        for dir_name in directories:
            dir_path = self.project_root / dir_name
            dir_path.mkdir(parents=True, exist_ok=True)
        
        logger.info("✅ Created necessary directories")
    
    def generate_env_file(self):
        """生成 .env 文件"""
        env_file = self.project_root / ".env"
        
        if env_file.exists():
            logger.info("✅ .env file already exists")
            return
        
        env_content = f"""# Trading System Environment Variables
TRADING_ENV={self.env}

# Kafka
TRADING_KAFKA_BOOTSTRAP_SERVERS={self.config['kafka']['bootstrap_servers']}
TRADING_KAFKA_GROUP_ID_PREFIX={self.config['kafka']['group_id_prefix']}

# ClickHouse
TRADING_CLICKHOUSE_HOST={self.config['clickhouse']['host']}
TRADING_CLICKHOUSE_PORT={self.config['clickhouse']['port']}
TRADING_CLICKHOUSE_DATABASE={self.config['clickhouse']['database']}
TRADING_CLICKHOUSE_USER={self.config['clickhouse']['user']}
TRADING_CLICKHOUSE_PASSWORD={self.config['clickhouse']['password']}

# Tiger API (需要填写)
TRADING_TIGER_APP_KEY=
TRADING_TIGER_APP_SECRET=
TRADING_TIGER_PRIVATE_KEY_PATH=
TRADING_TIGER_ACCOUNT=
TRADING_TIGER_SANDBOX={str(self.config['tiger']['sandbox']).lower()}
"""
        
        with open(env_file, 'w', encoding='utf-8') as f:
            f.write(env_content)
        
        logger.info("✅ Generated .env file (please add Tiger API credentials)")
    
    def test_connections(self) -> bool:
        """测试连接"""
        logger.info("Testing connections...")
        
        all_ok = True
        
        # 测试 Kafka
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=self.config['kafka']['bootstrap_servers'],
                value_serializer=lambda v: json.dumps(v).encode(),
                security_protocol=self.config['kafka']['security_protocol'],
                sasl_mechanism=self.config['kafka']['sasl_mechanism'],
                sasl_plain_username=self.config['kafka']['sasl_username'],
                sasl_plain_password=self.config['kafka']['sasl_password']
            )
            producer.close()
            logger.info("✅ Kafka connection successful")
        except Exception as e:
            logger.error(f"❌ Kafka connection failed: {e}")
            all_ok = False
        
        # 测试 ClickHouse (使用HTTP接口)
        try:
            import requests
            import os
            from dotenv import load_dotenv
            
            load_dotenv()
            
            ch_host = os.getenv('TRADING_CLICKHOUSE_HOST') or self.config['clickhouse']['host']
            ch_port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8124')
            ch_user = os.getenv('TRADING_CLICKHOUSE_USER') or self.config['clickhouse']['user']
            ch_password = os.getenv('TRADING_CLICKHOUSE_PASSWORD') or self.config['clickhouse']['password']
            
            base_url = f"http://{ch_host}:{ch_port}"
            
            response = requests.post(base_url, 
                                   data="SELECT 1", 
                                   auth=(ch_user, ch_password),
                                   timeout=10)
            
            if response.status_code == 200:
                logger.info(f"✅ ClickHouse connection successful (HTTP {ch_host}:{ch_port})")
            else:
                raise Exception(f"HTTP {response.status_code}: {response.text}")
                
        except Exception as e:
            logger.error(f"❌ ClickHouse connection failed: {e}")
            all_ok = False
        
        return all_ok
    
    def run(self) -> bool:
        """运行初始化流程"""
        logger.info("=" * 50)
        logger.info(f"Initializing Trading System - Environment: {self.env}")
        logger.info("=" * 50)
        
        steps = [
            ("Checking dependencies", self.check_dependencies),
            ("Creating directories", lambda: (self.create_directories(), True)[1]),
            ("Generating .env file", lambda: (self.generate_env_file(), True)[1]),
            ("Creating Kafka topics", self.create_kafka_topics),
            ("Initializing ClickHouse", self.init_clickhouse),
            ("Testing connections", self.test_connections)
        ]
        
        for step_name, step_func in steps:
            logger.info(f"\n{step_name}...")
            if not step_func():
                logger.error(f"❌ {step_name} failed")
                return False
            time.sleep(1)
        
        logger.info("\n" + "=" * 50)
        logger.info("✅ System initialization completed successfully!")
        logger.info("=" * 50)
        
        # 显示下一步
        self._show_next_steps()
        
        return True
    
    def _show_next_steps(self):
        """显示下一步操作"""
        next_steps = f"""
Next Steps:
-----------
1. Configure Tiger API credentials in .env file
2. Start infrastructure services:
   - Kafka: kafka-server-start.sh config/server.properties
   - ClickHouse: clickhouse-server --config-file=/etc/clickhouse-server/config.xml

3. Start trading services:
   python scripts/start_services.py --env {self.env}

4. Monitor system:
   - Logs: tail -f logs/*.log
   - Kafka: kafka-topics.sh --list --bootstrap-server localhost:9094
   - ClickHouse: clickhouse-client -q "SELECT * FROM system.tables WHERE database='trading'"

5. Run offline training:
   python research/offline/train_and_export.py

For more information, see docs/ARCHITECTURE.md
"""
        print(next_steps)


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Initialize Trading System")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to initialize (default: dev)"
    )
    parser.add_argument(
        "--skip-checks",
        action="store_true",
        help="Skip dependency checks"
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable verbose output"
    )
    
    args = parser.parse_args()
    
    # 配置日志
    log_level = "DEBUG" if args.verbose else "INFO"
    import logging
    logging.basicConfig(
        level=getattr(logging, log_level),
        format='%(asctime)s [%(levelname)s] %(message)s'
    )
    
    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            structlog.stdlib.add_logger_name,
            structlog.stdlib.add_log_level,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer()
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )
    
    # 运行初始化
    initializer = SystemInitializer(env=args.env)
    
    if args.skip_checks:
        logger.info("Skipping dependency checks...")
        initializer.check_dependencies = lambda: True
    
    success = initializer.run()
    
    sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()