#!/usr/bin/env python3
"""
美股分钟级实盘交易系统 - 健康检查脚本

功能：
1. 系统组件健康状态检查
2. 数据流验证
3. 性能指标监控
4. 生成健康报告
5. 告警通知（可选）
"""

import os
import sys
import time
import json
import argparse
import requests
import psutil
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from enum import Enum
import structlog
from tabulate import tabulate
import subprocess

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from configs.base import EnvConfig

logger = structlog.get_logger()


class HealthStatus(Enum):
    """健康状态枚举"""
    HEALTHY = "✅ Healthy"
    WARNING = "⚠️ Warning"
    CRITICAL = "❌ Critical"
    UNKNOWN = "❓ Unknown"


@dataclass
class ComponentHealth:
    """组件健康状态"""
    name: str
    status: HealthStatus
    latency_ms: Optional[float] = None
    message: str = ""
    details: Dict[str, Any] = None
    checked_at: datetime = None
    
    def __post_init__(self):
        if self.checked_at is None:
            self.checked_at = datetime.now(timezone.utc)
        if self.details is None:
            self.details = {}


@dataclass
class SystemMetrics:
    """系统指标"""
    cpu_percent: float
    memory_percent: float
    disk_percent: float
    network_io: Dict[str, int]
    process_count: int
    open_files: int


class HealthChecker:
    """健康检查器"""
    
    def __init__(self, env: str = "dev", verbose: bool = False):
        self.env = env
        self.verbose = verbose
        self.env_config = EnvConfig()
        self.health_results: List[ComponentHealth] = []
        self.start_time = datetime.now(timezone.utc)
        
        logger.info(f"HealthChecker initialized for environment: {env}")
    
    def check_all(self) -> bool:
        """执行所有健康检查"""
        logger.info("Starting comprehensive health check...")
        
        # 清空之前的结果
        self.health_results = []
        
        # 1. 基础设施检查
        self._check_infrastructure()
        
        # 2. 服务检查
        self._check_services()
        
        # 3. 数据流检查
        self._check_data_flow()
        
        # 4. 系统资源检查
        self._check_system_resources()
        
        # 5. 生成报告
        self._generate_report()
        
        # 判断整体健康状态
        critical_count = sum(1 for r in self.health_results if r.status == HealthStatus.CRITICAL)
        warning_count = sum(1 for r in self.health_results if r.status == HealthStatus.WARNING)
        
        if critical_count > 0:
            logger.error(f"System health check failed: {critical_count} critical issues found")
            return False
        elif warning_count > 0:
            logger.warning(f"System health check passed with warnings: {warning_count} warnings")
            return True
        else:
            logger.info("System health check passed: All components healthy")
            return True
    
    def _check_infrastructure(self):
        """检查基础设施组件"""
        logger.info("Checking infrastructure components...")
        
        # 检查 Kafka
        kafka_health = self._check_kafka()
        self.health_results.append(kafka_health)
        
        # 检查 ClickHouse
        clickhouse_health = self._check_clickhouse()
        self.health_results.append(clickhouse_health)
        
        # 检查网络连通性
        network_health = self._check_network()
        self.health_results.append(network_health)
    
    def _check_kafka(self) -> ComponentHealth:
        """检查 Kafka 健康状态"""
        try:
            from kafka import KafkaProducer, KafkaConsumer
            from kafka.errors import NoBrokersAvailable
            
            start_time = time.time()
            
            # 尝试创建生产者
            producer = KafkaProducer(
                bootstrap_servers=self.env_config.kafka_bootstrap_servers,
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000
            )
            
            # 获取集群元数据
            metadata = producer._metadata
            brokers = len(metadata.brokers())
            topics = len(metadata.topics())
            
            producer.close()
            
            latency_ms = (time.time() - start_time) * 1000
            
            return ComponentHealth(
                name="Kafka",
                status=HealthStatus.HEALTHY,
                latency_ms=latency_ms,
                message=f"Connected to {brokers} brokers, {topics} topics",
                details={
                    "brokers": brokers,
                    "topics": topics,
                    "bootstrap_servers": self.env_config.kafka_bootstrap_servers
                }
            )
            
        except NoBrokersAvailable:
            return ComponentHealth(
                name="Kafka",
                status=HealthStatus.CRITICAL,
                message="No Kafka brokers available",
                details={"bootstrap_servers": self.env_config.kafka_bootstrap_servers}
            )
        except Exception as e:
            return ComponentHealth(
                name="Kafka",
                status=HealthStatus.CRITICAL,
                message=f"Connection failed: {str(e)}",
                details={"error": str(e)}
            )
    
    def _check_clickhouse(self) -> ComponentHealth:
        """检查 ClickHouse 健康状态"""
        try:
            import requests
            from dotenv import load_dotenv
            
            load_dotenv()
            
            host = os.getenv('TRADING_CLICKHOUSE_HOST', self.env_config.clickhouse_host)
            port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8124')
            user = os.getenv('TRADING_CLICKHOUSE_USER', self.env_config.clickhouse_user)
            password = os.getenv('TRADING_CLICKHOUSE_PASSWORD', self.env_config.clickhouse_password)
            database = self.env_config.clickhouse_database
            
            url = f"http://{host}:{port}"
            
            start_time = time.time()
            
            # 测试连接
            response = requests.post(
                url,
                data="SELECT version()",
                auth=(user, password) if password else None,
                timeout=5
            )
            
            if response.status_code != 200:
                raise Exception(f"HTTP {response.status_code}: {response.text}")
            
            version = response.text.strip()
            latency_ms = (time.time() - start_time) * 1000
            
            # 检查数据库和表
            check_db_query = f"SELECT count() FROM system.tables WHERE database='{database}'"
            response = requests.post(
                url,
                data=check_db_query,
                auth=(user, password) if password else None,
                timeout=5
            )
            
            table_count = int(response.text.strip()) if response.status_code == 200 else 0
            
            # 检查最近数据
            check_data_query = f"""
                SELECT count() as cnt, max(timestamp) as latest 
                FROM {database}.market_bars_1m_core 
                WHERE timestamp > now() - INTERVAL 1 DAY
            """
            
            try:
                response = requests.post(
                    url,
                    data=check_data_query,
                    auth=(user, password) if password else None,
                    timeout=5
                )
                
                if response.status_code == 200 and response.text.strip():
                    parts = response.text.strip().split('\t')
                    recent_data_count = int(parts[0]) if parts[0] else 0
                    latest_data = parts[1] if len(parts) > 1 else "N/A"
                else:
                    recent_data_count = 0
                    latest_data = "No data"
            except:
                recent_data_count = 0
                latest_data = "Table not found"
            
            return ComponentHealth(
                name="ClickHouse",
                status=HealthStatus.HEALTHY,
                latency_ms=latency_ms,
                message=f"Version: {version}, {table_count} tables in {database}",
                details={
                    "version": version,
                    "database": database,
                    "tables": table_count,
                    "recent_data_count": recent_data_count,
                    "latest_data": latest_data
                }
            )
            
        except Exception as e:
            return ComponentHealth(
                name="ClickHouse",
                status=HealthStatus.CRITICAL,
                message=f"Connection failed: {str(e)}",
                details={"error": str(e)}
            )
    
    def _check_network(self) -> ComponentHealth:
        """检查网络连通性"""
        try:
            import socket
            
            # 检查 DNS 解析
            start_time = time.time()
            socket.gethostbyname("www.google.com")
            dns_latency = (time.time() - start_time) * 1000
            
            # 检查外网连通性
            start_time = time.time()
            response = requests.get("https://api.github.com", timeout=5)
            http_latency = (time.time() - start_time) * 1000
            
            status = HealthStatus.HEALTHY
            if dns_latency > 100 or http_latency > 1000:
                status = HealthStatus.WARNING
            
            return ComponentHealth(
                name="Network",
                status=status,
                latency_ms=http_latency,
                message=f"DNS: {dns_latency:.1f}ms, HTTP: {http_latency:.1f}ms",
                details={
                    "dns_latency_ms": dns_latency,
                    "http_latency_ms": http_latency
                }
            )
            
        except Exception as e:
            return ComponentHealth(
                name="Network",
                status=HealthStatus.CRITICAL,
                message=f"Network check failed: {str(e)}",
                details={"error": str(e)}
            )
    
    def _check_services(self):
        """检查各个服务状态"""
        logger.info("Checking service health...")
        
        services = [
            ("Clock Service", 8001),
            ("Tiger Collector", 8002),
            ("Qlib Online", 8003),
            ("Decision Engine", 8004),
            ("Tiger Adapter", 8005)
        ]
        
        for service_name, port in services:
            health = self._check_service(service_name, port)
            self.health_results.append(health)
    
    def _check_service(self, name: str, port: int) -> ComponentHealth:
        """检查单个服务健康状态"""
        try:
            # 检查进程是否在运行
            process_running = self._is_process_running_on_port(port)
            
            if not process_running:
                return ComponentHealth(
                    name=name,
                    status=HealthStatus.CRITICAL,
                    message="Service not running",
                    details={"port": port}
                )
            
            # 尝试健康检查端点
            health_url = f"http://localhost:{port}/health"
            
            try:
                start_time = time.time()
                response = requests.get(health_url, timeout=2)
                latency_ms = (time.time() - start_time) * 1000
                
                if response.status_code == 200:
                    health_data = response.json() if response.text else {}
                    
                    return ComponentHealth(
                        name=name,
                        status=HealthStatus.HEALTHY,
                        latency_ms=latency_ms,
                        message="Service responding",
                        details={
                            "port": port,
                            "health_data": health_data
                        }
                    )
                else:
                    return ComponentHealth(
                        name=name,
                        status=HealthStatus.WARNING,
                        latency_ms=latency_ms,
                        message=f"Health check returned {response.status_code}",
                        details={"port": port, "status_code": response.status_code}
                    )
                    
            except requests.exceptions.RequestException:
                # 服务运行但健康检查端点不可用
                return ComponentHealth(
                    name=name,
                    status=HealthStatus.WARNING,
                    message="Service running but health endpoint not responding",
                    details={"port": port}
                )
                
        except Exception as e:
            return ComponentHealth(
                name=name,
                status=HealthStatus.UNKNOWN,
                message=f"Check failed: {str(e)}",
                details={"error": str(e)}
            )
    
    def _is_process_running_on_port(self, port: int) -> bool:
        """检查是否有进程在指定端口上监听"""
        for conn in psutil.net_connections():
            if conn.laddr.port == port and conn.status == 'LISTEN':
                return True
        return False
    
    def _check_data_flow(self):
        """检查数据流状态"""
        logger.info("Checking data flow...")
        
        # 检查 Kafka 消息流
        kafka_flow = self._check_kafka_data_flow()
        self.health_results.append(kafka_flow)
        
        # 检查 ClickHouse 数据写入
        ch_flow = self._check_clickhouse_data_flow()
        self.health_results.append(ch_flow)
    
    def _check_kafka_data_flow(self) -> ComponentHealth:
        """检查 Kafka 数据流"""
        try:
            from kafka import KafkaConsumer
            
            consumer = KafkaConsumer(
                bootstrap_servers=self.env_config.kafka_bootstrap_servers,
                auto_offset_reset='latest',
                consumer_timeout_ms=5000
            )
            
            # 获取所有 topics
            topics = consumer.topics()
            
            # 检查关键 topics
            expected_topics = [
                'clock.v1',
                f'market.{self.env}.v1',
                f'signals.{self.env}.v1.all'
            ]
            
            missing_topics = [t for t in expected_topics if t not in topics]
            
            consumer.close()
            
            if missing_topics:
                return ComponentHealth(
                    name="Kafka Data Flow",
                    status=HealthStatus.WARNING,
                    message=f"Missing topics: {', '.join(missing_topics)}",
                    details={
                        "total_topics": len(topics),
                        "missing_topics": missing_topics
                    }
                )
            else:
                return ComponentHealth(
                    name="Kafka Data Flow",
                    status=HealthStatus.HEALTHY,
                    message=f"{len(topics)} topics available",
                    details={"topics": len(topics)}
                )
                
        except Exception as e:
            return ComponentHealth(
                name="Kafka Data Flow",
                status=HealthStatus.CRITICAL,
                message=f"Failed to check data flow: {str(e)}",
                details={"error": str(e)}
            )
    
    def _check_clickhouse_data_flow(self) -> ComponentHealth:
        """检查 ClickHouse 数据流"""
        try:
            import requests
            from dotenv import load_dotenv
            
            load_dotenv()
            
            host = os.getenv('TRADING_CLICKHOUSE_HOST', self.env_config.clickhouse_host)
            port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8124')
            user = os.getenv('TRADING_CLICKHOUSE_USER', self.env_config.clickhouse_user)
            password = os.getenv('TRADING_CLICKHOUSE_PASSWORD', self.env_config.clickhouse_password)
            database = self.env_config.clickhouse_database
            
            url = f"http://{host}:{port}"
            
            # 检查最近1小时的数据写入
            query = f"""
                SELECT 
                    count() as total_rows,
                    uniqExact(symbol) as unique_symbols,
                    max(timestamp) as latest_timestamp,
                    min(timestamp) as earliest_timestamp
                FROM {database}.market_bars_1m_core
                WHERE timestamp > now() - INTERVAL 1 HOUR
            """
            
            response = requests.post(
                url,
                data=query,
                auth=(user, password) if password else None,
                timeout=5
            )
            
            if response.status_code == 200 and response.text.strip():
                parts = response.text.strip().split('\t')
                total_rows = int(parts[0]) if parts[0] else 0
                unique_symbols = int(parts[1]) if len(parts) > 1 and parts[1] else 0
                latest_timestamp = parts[2] if len(parts) > 2 else "N/A"
                
                if total_rows == 0:
                    status = HealthStatus.WARNING
                    message = "No recent data in last hour"
                else:
                    status = HealthStatus.HEALTHY
                    message = f"{total_rows} rows, {unique_symbols} symbols in last hour"
                
                return ComponentHealth(
                    name="ClickHouse Data Flow",
                    status=status,
                    message=message,
                    details={
                        "total_rows": total_rows,
                        "unique_symbols": unique_symbols,
                        "latest_timestamp": latest_timestamp
                    }
                )
            else:
                return ComponentHealth(
                    name="ClickHouse Data Flow",
                    status=HealthStatus.WARNING,
                    message="No data tables found",
                    details={"database": database}
                )
                
        except Exception as e:
            return ComponentHealth(
                name="ClickHouse Data Flow",
                status=HealthStatus.UNKNOWN,
                message=f"Failed to check data flow: {str(e)}",
                details={"error": str(e)}
            )
    
    def _check_system_resources(self):
        """检查系统资源"""
        logger.info("Checking system resources...")
        
        try:
            # CPU 使用率
            cpu_percent = psutil.cpu_percent(interval=1)
            
            # 内存使用率
            memory = psutil.virtual_memory()
            memory_percent = memory.percent
            
            # 磁盘使用率
            disk = psutil.disk_usage('/')
            disk_percent = disk.percent
            
            # 网络 I/O
            net_io = psutil.net_io_counters()
            
            # 进程数
            process_count = len(psutil.pids())
            
            # 打开文件数
            try:
                open_files = len(psutil.Process().open_files())
            except:
                open_files = 0
            
            # 判断健康状态
            if cpu_percent > 90 or memory_percent > 90 or disk_percent > 90:
                status = HealthStatus.CRITICAL
                message = "System resources critical"
            elif cpu_percent > 70 or memory_percent > 70 or disk_percent > 80:
                status = HealthStatus.WARNING
                message = "System resources high"
            else:
                status = HealthStatus.HEALTHY
                message = "System resources normal"
            
            self.health_results.append(ComponentHealth(
                name="System Resources",
                status=status,
                message=message,
                details={
                    "cpu_percent": cpu_percent,
                    "memory_percent": memory_percent,
                    "memory_available_gb": memory.available / (1024**3),
                    "disk_percent": disk_percent,
                    "disk_free_gb": disk.free / (1024**3),
                    "process_count": process_count,
                    "network_sent_mb": net_io.bytes_sent / (1024**2),
                    "network_recv_mb": net_io.bytes_recv / (1024**2)
                }
            ))
            
        except Exception as e:
            self.health_results.append(ComponentHealth(
                name="System Resources",
                status=HealthStatus.UNKNOWN,
                message=f"Failed to check resources: {str(e)}",
                details={"error": str(e)}
            ))
    
    def _generate_report(self):
        """生成健康检查报告"""
        logger.info("\n" + "=" * 60)
        logger.info("HEALTH CHECK REPORT")
        logger.info("=" * 60)
        
        # 统计
        total = len(self.health_results)
        healthy = sum(1 for r in self.health_results if r.status == HealthStatus.HEALTHY)
        warning = sum(1 for r in self.health_results if r.status == HealthStatus.WARNING)
        critical = sum(1 for r in self.health_results if r.status == HealthStatus.CRITICAL)
        unknown = sum(1 for r in self.health_results if r.status == HealthStatus.UNKNOWN)
        
        # 概览
        logger.info(f"\nEnvironment: {self.env}")
        logger.info(f"Check Time: {self.start_time.strftime('%Y-%m-%d %H:%M:%S UTC')}")
        logger.info(f"Duration: {(datetime.now(timezone.utc) - self.start_time).total_seconds():.2f}s")
        
        logger.info(f"\nSummary:")
        logger.info(f"  Total Checks: {total}")
        logger.info(f"  ✅ Healthy: {healthy}")
        logger.info(f"  ⚠️  Warning: {warning}")
        logger.info(f"  ❌ Critical: {critical}")
        logger.info(f"  ❓ Unknown: {unknown}")
        
        # 详细结果表格
        table_data = []
        for result in self.health_results:
            latency = f"{result.latency_ms:.1f}ms" if result.latency_ms else "N/A"
            table_data.append([
                result.name,
                result.status.value,
                latency,
                result.message[:50] + "..." if len(result.message) > 50 else result.message
            ])
        
        logger.info("\nDetailed Results:")
        print(tabulate(
            table_data,
            headers=["Component", "Status", "Latency", "Message"],
            tablefmt="grid"
        ))
        
        # 显示 critical 和 warning 的详细信息
        if critical > 0 or warning > 0:
            logger.info("\nIssues Details:")
            for result in self.health_results:
                if result.status in [HealthStatus.CRITICAL, HealthStatus.WARNING]:
                    logger.info(f"\n{result.name}:")
                    logger.info(f"  Status: {result.status.value}")
                    logger.info(f"  Message: {result.message}")
                    if result.details and self.verbose:
                        logger.info(f"  Details: {json.dumps(result.details, indent=4)}")
        
        # 建议
        if critical > 0:
            logger.error("\n⚠️ CRITICAL issues detected! Immediate action required.")
            logger.info("Recommendations:")
            logger.info("  1. Check service logs for errors")
            logger.info("  2. Verify infrastructure components are running")
            logger.info("  3. Run 'python scripts/start_services.py' to restart services")
        elif warning > 0:
            logger.warning("\n⚠️ Warnings detected. System may not be fully operational.")
            logger.info("Recommendations:")
            logger.info("  1. Review warning messages above")
            logger.info("  2. Monitor system for degradation")
            logger.info("  3. Consider restarting affected services")
        else:
            logger.info("\n✅ All systems operational!")
    
    def export_json(self, filepath: Optional[str] = None) -> str:
        """导出健康检查结果为 JSON"""
        if not filepath:
            filepath = f"health_report_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        
        report = {
            "environment": self.env,
            "timestamp": self.start_time.isoformat(),
            "duration_seconds": (datetime.now(timezone.utc) - self.start_time).total_seconds(),
            "summary": {
                "total": len(self.health_results),
                "healthy": sum(1 for r in self.health_results if r.status == HealthStatus.HEALTHY),
                "warning": sum(1 for r in self.health_results if r.status == HealthStatus.WARNING),
                "critical": sum(1 for r in self.health_results if r.status == HealthStatus.CRITICAL),
                "unknown": sum(1 for r in self.health_results if r.status == HealthStatus.UNKNOWN)
            },
            "results": [
                {
                    "name": r.name,
                    "status": r.status.value,
                    "latency_ms": r.latency_ms,
                    "message": r.message,
                    "details": r.details,
                    "checked_at": r.checked_at.isoformat()
                }
                for r in self.health_results
            ]
        }
        
        with open(filepath, 'w') as f:
            json.dump(report, f, indent=2, default=str)
        
        logger.info(f"Report exported to: {filepath}")
        return filepath


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Health Check")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to check (default: dev)"
    )
    parser.add_argument(
        "--export",
        action="store_true",
        help="Export report to JSON file"
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Show detailed information"
    )
    parser.add_argument(
        "--watch",
        type=int,
        metavar="SECONDS",
        help="Continuously check health every N seconds"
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
    
    # 创建健康检查器
    checker = HealthChecker(env=args.env, verbose=args.verbose)
    
    if args.watch:
        # 持续监控模式
        logger.info(f"Starting continuous health monitoring (interval: {args.watch}s)")
        logger.info("Press Ctrl+C to stop")
        
        try:
            while True:
                os.system('clear' if os.name == 'posix' else 'cls')
                checker.check_all()
                
                if args.export:
                    checker.export_json()
                
                time.sleep(args.watch)
        except KeyboardInterrupt:
            logger.info("\nHealth monitoring stopped")
    else:
        # 单次检查
        success = checker.check_all()
        
        if args.export:
            checker.export_json()
        
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()