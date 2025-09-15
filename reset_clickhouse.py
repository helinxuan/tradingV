#!/usr/bin/env python3
"""
重置ClickHouse数据库脚本
1. 删除trading数据库
2. 重新运行init.py初始化
"""

import os
import sys
import subprocess
import requests
from pathlib import Path
from dotenv import load_dotenv
import structlog

logger = structlog.get_logger()

def load_clickhouse_config():
    """加载ClickHouse配置"""
    load_dotenv()
    
    # 从环境变量或默认配置获取
    ch_host = os.getenv('TRADING_CLICKHOUSE_HOST', '192.168.0.3')
    ch_port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8123')
    ch_user = os.getenv('TRADING_CLICKHOUSE_USER', 'default')
    ch_password = os.getenv('TRADING_CLICKHOUSE_PASSWORD', '123456')
    ch_database = os.getenv('TRADING_CLICKHOUSE_DATABASE', 'trading')
    
    return {
        'host': ch_host,
        'port': ch_port,
        'user': ch_user,
        'password': ch_password,
        'database': ch_database
    }

def execute_clickhouse_sql(config, sql):
    """执行ClickHouse SQL"""
    base_url = f"http://{config['host']}:{config['port']}"
    auth = (config['user'], config['password'])
    
    try:
        response = requests.post(base_url, data=sql, auth=auth, timeout=30)
        if response.status_code == 200:
            return True, response.text
        else:
            return False, f"HTTP {response.status_code}: {response.text}"
    except Exception as e:
        return False, str(e)

def drop_database(config):
    """删除trading数据库"""
    logger.info("🗑️ 删除trading数据库...")
    
    # 删除数据库
    sql = f"DROP DATABASE IF EXISTS {config['database']}"
    success, result = execute_clickhouse_sql(config, sql)
    
    if success:
        logger.info(f"✅ 数据库 {config['database']} 删除成功")
        return True
    else:
        logger.error(f"❌ 删除数据库失败: {result}")
        return False

def verify_database_dropped(config):
    """验证数据库已删除"""
    logger.info("🔍 验证数据库已删除...")
    
    sql = "SHOW DATABASES"
    success, result = execute_clickhouse_sql(config, sql)
    
    if success:
        if config['database'] not in result:
            logger.info(f"✅ 确认数据库 {config['database']} 已删除")
            return True
        else:
            logger.warning(f"⚠️ 数据库 {config['database']} 仍然存在")
            return False
    else:
        logger.error(f"❌ 验证失败: {result}")
        return False

def run_init_script():
    """运行init.py初始化脚本"""
    logger.info("🚀 运行init.py重新初始化...")
    
    try:
        # 运行init.py
        result = subprocess.run([
            sys.executable, "init.py", "--env", "dev", "--verbose"
        ], capture_output=True, text=True, cwd=Path(__file__).parent)
        
        if result.returncode == 0:
            logger.info("✅ init.py 执行成功")
            logger.info("输出:")
            print(result.stdout)
            return True
        else:
            logger.error(f"❌ init.py 执行失败 (返回码: {result.returncode})")
            logger.error("错误输出:")
            print(result.stderr)
            return False
            
    except Exception as e:
        logger.error(f"❌ 运行init.py时出错: {e}")
        return False

def verify_initialization(config):
    """验证初始化是否成功"""
    logger.info("🔍 验证初始化结果...")
    
    # 检查数据库是否存在
    sql = "SHOW DATABASES"
    success, result = execute_clickhouse_sql(config, sql)
    
    if not success:
        logger.error(f"❌ 无法查询数据库: {result}")
        return False
    
    if config['database'] not in result:
        logger.error(f"❌ 数据库 {config['database']} 未创建")
        return False
    
    logger.info(f"✅ 数据库 {config['database']} 已创建")
    
    # 检查表是否创建
    sql = f"SHOW TABLES FROM {config['database']}"
    success, result = execute_clickhouse_sql(config, sql)
    
    if success:
        tables = [line.strip() for line in result.strip().split('\n') if line.strip()]
        logger.info(f"✅ 创建了 {len(tables)} 个表: {', '.join(tables)}")
        return True
    else:
        logger.error(f"❌ 无法查询表: {result}")
        return False

def main():
    """主函数"""
    logger.info("=" * 60)
    logger.info("🔄 ClickHouse数据库重置脚本")
    logger.info("=" * 60)
    
    # 加载配置
    config = load_clickhouse_config()
    logger.info(f"ClickHouse配置: {config['host']}:{config['port']}")
    
    # 步骤1: 删除数据库
    if not drop_database(config):
        logger.error("❌ 删除数据库失败，退出")
        return False
    
    # 步骤2: 验证删除
    if not verify_database_dropped(config):
        logger.error("❌ 数据库删除验证失败，退出")
        return False
    
    # 步骤3: 运行init.py
    if not run_init_script():
        logger.error("❌ init.py执行失败，退出")
        return False
    
    # 步骤4: 验证初始化
    if not verify_initialization(config):
        logger.error("❌ 初始化验证失败")
        return False
    
    logger.info("=" * 60)
    logger.info("🎉 ClickHouse数据库重置完成！")
    logger.info("=" * 60)
    
    # 显示下一步
    logger.info("""
下一步操作:
1. 检查ClickHouse Web界面: http://192.168.0.3:8123
2. 运行数据检查: python check_clickhouse_data.py
3. 启动服务: python scripts/start_services.py
""")
    
    return True

if __name__ == "__main__":
    # 配置日志
    import logging
    logging.basicConfig(
        level=logging.INFO,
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
    
    success = main()
    sys.exit(0 if success else 1)
