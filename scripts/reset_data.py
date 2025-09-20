#!/usr/bin/env python3
"""
一键重置脚本 - 清空所有 Kafka 和 ClickHouse 数据
专门用于调试，不需要任何参数
"""

import sys
import os
import asyncio
import time
from typing import List

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import structlog
from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import KafkaError
from configs.base import TradingConfig
from infrastructure.clickhouse.client import create_client

logger = structlog.get_logger()


class QuickReset:
    def __init__(self):
        self.config = TradingConfig.load()
        self.config.env.env = "dev"  # 固定为 dev 环境
        
        # ClickHouse 客户端
        self.ch_client = create_client(
            host=self.config.env.clickhouse_host,
            port=self.config.env.clickhouse_http_port,
            database=self.config.env.clickhouse_database,
            username=self.config.env.clickhouse_user,
            password=self.config.env.clickhouse_password,
        )
        
        # Kafka 客户端
        self.kafka_admin = KafkaAdminClient(
            bootstrap_servers=self.config.env.kafka_bootstrap_servers.split(","),
            request_timeout_ms=30000,
        )
        
        print("🚀 快速重置工具 - dev 环境")
        print("📊 将清空所有 Kafka 主题和 ClickHouse 表数据（保留结构）")
    
    def get_kafka_topics(self) -> List[str]:
        """获取需要清理的 Kafka 主题"""
        kafka_topics = self.config.kafka_topics
        env = "dev"
        
        topics = [
            kafka_topics.orders.format(env=env),
            kafka_topics.fills.format(env=env),
            kafka_topics.signals.format(env=env, strategy='momentum'),
            kafka_topics.market.format(env=env),
            kafka_topics.features.format(env=env),
            kafka_topics.positions.format(env=env),
            kafka_topics.account.format(env=env),
            kafka_topics.admin,
        ]
        return topics
    
    def clean_clickhouse(self) -> bool:
        """清空 ClickHouse 表数据"""
        tables = [
            "trading.orders_unified_core",
            "trading.fills_core", 
            "trading.positions_snapshot",
            "trading.account_snapshot",
            "trading.market_bars_1m_core"
        ]
        
        print("📊 清空 ClickHouse 表数据...")
        success_count = 0
        
        for table in tables:
            try:
                self.ch_client.execute(f"TRUNCATE TABLE {table}")
                print(f"  ✅ {table}")
                success_count += 1
            except Exception as e:
                print(f"  ❌ {table}: {e}")
        
        print(f"📊 ClickHouse 清理完成: {success_count}/{len(tables)}")
        return success_count == len(tables)
    
    def clean_kafka(self) -> bool:
        """删除并重建 Kafka 主题"""
        topics = self.get_kafka_topics()
        
        print("📨 重置 Kafka 主题...")
        
        try:
            # 删除主题
            print("  🗑️ 删除现有主题...")
            try:
                delete_result = self.kafka_admin.delete_topics(topics, timeout_ms=30000)
                time.sleep(2)  # 等待删除完成
                print("  ✅ 主题删除完成")
            except Exception as e:
                print(f"  ⚠️ 删除主题时出错: {e}")
            
            # 等待删除传播
            print("  ⏳ 等待删除传播...")
            time.sleep(3)
            
            # 重建主题
            print("  🔧 重建主题...")
            from init import SystemInitializer
            initializer = SystemInitializer(env="dev")
            if initializer.create_kafka_topics():
                print("  ✅ 主题重建完成")
                return True
            else:
                print("  ❌ 主题重建失败")
                return False
                
        except Exception as e:
            print(f"  ❌ Kafka 重置失败: {e}")
            return False
    
    def run(self):
        """执行快速重置"""
        print("\n🧹 开始快速重置...")
        
        # 清理 ClickHouse
        ch_success = self.clean_clickhouse()
        
        # 清理 Kafka
        kafka_success = self.clean_kafka()
        
        print("\n📋 重置结果:")
        print(f"  ClickHouse: {'✅ 成功' if ch_success else '❌ 失败'}")
        print(f"  Kafka: {'✅ 成功' if kafka_success else '❌ 失败'}")
        
        if ch_success and kafka_success:
            print("\n🎉 快速重置完成！所有数据已清空，可以开始新的测试。")
        else:
            print("\n⚠️ 重置过程中有部分失败，请检查日志。")
        
        return ch_success and kafka_success


def main():
    """主函数"""
    try:
        resetter = QuickReset()
        success = resetter.run()
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n❌ 用户中断")
        sys.exit(1)
    except Exception as e:
        print(f"\n💥 重置失败: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
