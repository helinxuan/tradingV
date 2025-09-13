#!/usr/bin/env python3
"""
交易系统健康检查脚本

使用方法：
python scripts/health_check.py --env dev
python scripts/health_check.py --env dev --detailed
"""

import os
import sys
import argparse
import time
import requests
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timedelta
import yaml
import structlog
from dataclasses import dataclass

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

logger = structlog.get_logger()


@dataclass
class HealthCheckResult:
    """健康检查结果"""
    service: str
    status: str  # "healthy", "degraded", "unhealthy"
    message: str
    details: Dict = None
    latency_ms: Optional[float] = None


class HealthChecker:
    """健康检查器"""
    
    def __init__(self, env: str = "dev"):
        self.env = env
        self.project_root = project_root
        
        # 加载配置
        config_file = self.project_root / "configs" / f"{env}.yaml"
        with open(config_file, 'r', encoding='utf-8') as f:
            self.config = yaml.safe_load(f)
        
        logger.info("Health checker initialized", env=env)
    
    def check_kafka(self) -> HealthCheckResult:
        """检查 Kafka 连接"""
        start_time = time.time()
        
        try:
            from kafka import KafkaProducer, KafkaConsumer
            from kafka.errors import KafkaError
            
            # 创建生产者测试连接
            producer = KafkaProducer(
                bootstrap_servers=self.config['kafka']['bootstrap_servers'],
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000
            )
            
            # 获取集群元数据
            metadata = producer.client.cluster
            topics = list(metadata.topics())
            
            producer.close()
            
            latency = (time.time() - start_time) * 1000
            
            return HealthCheckResult(
                service="kafka",
                status="healthy",
                message=f"Connected successfully",
                details={
                    "bootstrap_servers": self.config['kafka']['bootstrap_servers'],
                    "topic_count": len(topics),
                    "topics": topics[:10]  # 只显示前10个
                },
                latency_ms=latency
            )
            
        except Exception as e:
            latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="kafka",
                status="unhealthy",
                message=f"Connection failed: {str(e)}",
                latency_ms=latency
            )
    
    def check_clickhouse(self) -> HealthCheckResult:
        """检查 ClickHouse 连接"""
        start_time = time.time()
        
        try:
            ch_host = self.config['clickhouse']['host']
            ch_port = self.config['clickhouse'].get('http_port', 8124)
            ch_user = self.config['clickhouse']['user']
            ch_password = self.config['clickhouse']['password']
            ch_database = self.config['clickhouse']['database']
            
            # HTTP 连接测试
            base_url = f"http://{ch_host}:{ch_port}"
            
            # 检查服务器状态
            response = requests.get(f"{base_url}/ping", timeout=5)
            
            if response.status_code != 200:
                raise Exception(f"Ping failed: {response.status_code}")
            
            # 检查数据库连接
            response = requests.post(
                base_url,
                data=f"SELECT version(), count() FROM system.tables WHERE database = '{ch_database}'",
                auth=(ch_user, ch_password),
                timeout=10
            )
            
            if response.status_code != 200:
                raise Exception(f"Query failed: {response.text}")
            
            result = response.text.strip().split('\t')
            version = result[0] if result else "unknown"
            table_count = int(result[1]) if len(result) > 1 else 0
            
            latency = (time.time() - start_time) * 1000
            
            return HealthCheckResult(
                service="clickhouse",
                status="healthy",
                message=f"Connected successfully",
                details={
                    "host": f"{ch_host}:{ch_port}",
                    "database": ch_database,
                    "version": version,
                    "table_count": table_count
                },
                latency_ms=latency
            )
            
        except Exception as e:
            latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="clickhouse",
                status="unhealthy",
                message=f"Connection failed: {str(e)}",
                latency_ms=latency
            )
    
    def check_data_freshness(self) -> HealthCheckResult:
        """检查数据新鲜度"""
        start_time = time.time()
        
        try:
            ch_host = self.config['clickhouse']['host']
            ch_port = self.config['clickhouse'].get('http_port', 8124)
            ch_user = self.config['clickhouse']['user']
            ch_password = self.config['clickhouse']['password']
            
            base_url = f"http://{ch_host}:{ch_port}"
            
            # 查询最新数据时间
            query = """
            SELECT 
                max(timestamp) as latest_timestamp,
                count() as total_records,
                uniq(symbol) as symbol_count
            FROM trading.market_bars_1m_core 
            WHERE timestamp >= now() - INTERVAL 1 DAY
            """
            
            response = requests.post(
                base_url,
                data=query,
                auth=(ch_user, ch_password),
                timeout=10
            )
            
            if response.status_code != 200:
                raise Exception(f"Query failed: {response.text}")
            
            result = response.text.strip().split('\t')
            if len(result) < 3:
                raise Exception("No data found")
            
            latest_timestamp = result[0]
            total_records = int(result[1])
            symbol_count = int(result[2])
            
            # 检查数据是否过期
            if latest_timestamp and latest_timestamp != '\\N':
                latest_time = datetime.fromisoformat(latest_timestamp.replace(' ', 'T'))
                time_diff = datetime.utcnow() - latest_time
                
                status = "healthy"
                if time_diff > timedelta(hours=1):
                    status = "degraded" if time_diff < timedelta(hours=24) else "unhealthy"
                
                latency = (time.time() - start_time) * 1000
                
                return HealthCheckResult(
                    service="data_freshness",
                    status=status,
                    message=f"Latest data: {time_diff} ago",
                    details={
                        "latest_timestamp": latest_timestamp,
                        "total_records_24h": total_records,
                        "symbol_count": symbol_count,
                        "age_minutes": int(time_diff.total_seconds() / 60)
                    },
                    latency_ms=latency
                )
            else:
                return HealthCheckResult(
                    service="data_freshness",
                    status="unhealthy",
                    message="No recent data found"
                )
                
        except Exception as e:
            latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="data_freshness",
                status="unhealthy",
                message=f"Check failed: {str(e)}",
                latency_ms=latency
            )
    
    def check_service_processes(self) -> List[HealthCheckResult]:
        """检查服务进程"""
        results = []
        
        services = {
            "clock": 8001,
            "tiger_collector": 8002,
            "qlib_online": 8003,
            "decision_engine": 8004,
            "tiger_adapter": 8005
        }
        
        for service_name, port in services.items():
            start_time = time.time()
            
            try:
                # 尝试连接服务端口
                import socket
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(2)
                result = sock.connect_ex(('localhost', port))
                sock.close()
                
                latency = (time.time() - start_time) * 1000
                
                if result == 0:
                    results.append(HealthCheckResult(
                        service=f"service_{service_name}",
                        status="healthy",
                        message=f"Service responding on port {port}",
                        details={"port": port},
                        latency_ms=latency
                    ))
                else:
                    results.append(HealthCheckResult(
                        service=f"service_{service_name}",
                        status="unhealthy",
                        message=f"Service not responding on port {port}",
                        details={"port": port},
                        latency_ms=latency
                    ))
                    
            except Exception as e:
                latency = (time.time() - start_time) * 1000
                results.append(HealthCheckResult(
                    service=f"service_{service_name}",
                    status="unhealthy",
                    message=f"Check failed: {str(e)}",
                    latency_ms=latency
                ))
        
        return results
    
    def check_disk_space(self) -> HealthCheckResult:
        """检查磁盘空间"""
        start_time = time.time()
        
        try:
            import shutil
            
            # 检查项目根目录磁盘空间
            total, used, free = shutil.disk_usage(self.project_root)
            
            total_gb = total / (1024**3)
            used_gb = used / (1024**3)
            free_gb = free / (1024**3)
            usage_pct = (used / total) * 100
            
            status = "healthy"
            if usage_pct > 90:
                status = "unhealthy"
            elif usage_pct > 80:
                status = "degraded"
            
            latency = (time.time() - start_time) * 1000
            
            return HealthCheckResult(
                service="disk_space",
                status=status,
                message=f"Disk usage: {usage_pct:.1f}%",
                details={
                    "total_gb": round(total_gb, 2),
                    "used_gb": round(used_gb, 2),
                    "free_gb": round(free_gb, 2),
                    "usage_percent": round(usage_pct, 1)
                },
                latency_ms=latency
            )
            
        except Exception as e:
            latency = (time.time() - start_time) * 1000
            return HealthCheckResult(
                service="disk_space",
                status="unhealthy",
                message=f"Check failed: {str(e)}",
                latency_ms=latency
            )
    
    def run_all_checks(self, detailed: bool = False) -> List[HealthCheckResult]:
        """运行所有健康检查"""
        logger.info("Starting health checks...")
        
        results = []
        
        # 基础设施检查
        results.append(self.check_kafka())
        results.append(self.check_clickhouse())
        results.append(self.check_data_freshness())
        results.append(self.check_disk_space())
        
        # 详细检查
        if detailed:
            results.extend(self.check_service_processes())
        
        return results
    
    def print_results(self, results: List[HealthCheckResult], detailed: bool = False):
        """打印健康检查结果"""
        print("\n" + "=" * 80)
        print(f"Trading System Health Check - Environment: {self.env}")
        print(f"Timestamp: {datetime.now().isoformat()}")
        print("=" * 80)
        
        # 统计
        healthy_count = sum(1 for r in results if r.status == "healthy")
        degraded_count = sum(1 for r in results if r.status == "degraded")
        unhealthy_count = sum(1 for r in results if r.status == "unhealthy")
        
        # 总体状态
        if unhealthy_count > 0:
            overall_status = "🔴 UNHEALTHY"
        elif degraded_count > 0:
            overall_status = "🟡 DEGRADED"
        else:
            overall_status = "🟢 HEALTHY"
        
        print(f"\nOverall Status: {overall_status}")
        print(f"Services: {healthy_count} healthy, {degraded_count} degraded, {unhealthy_count} unhealthy")
        print("\nComponent Status:")
        print("-" * 80)
        
        for result in results:
            # 状态图标
            if result.status == "healthy":
                icon = "🟢"
            elif result.status == "degraded":
                icon = "🟡"
            else:
                icon = "🔴"
            
            # 延迟信息
            latency_info = f" ({result.latency_ms:.0f}ms)" if result.latency_ms else ""
            
            print(f"{icon} {result.service:<20} {result.status.upper():<10} {result.message}{latency_info}")
            
            # 详细信息
            if detailed and result.details:
                for key, value in result.details.items():
                    print(f"   {key}: {value}")
        
        print("-" * 80)
        
        # 建议
        if unhealthy_count > 0:
            print("\n⚠️  Action Required:")
            for result in results:
                if result.status == "unhealthy":
                    print(f"   - Fix {result.service}: {result.message}")
        
        print()


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Health Checker")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to check (default: dev)"
    )
    parser.add_argument(
        "--detailed",
        action="store_true",
        help="Run detailed checks including service processes"
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Output results in JSON format"
    )
    parser.add_argument(
        "--watch",
        type=int,
        metavar="INTERVAL",
        help="Continuously monitor with given interval in seconds"
    )
    
    args = parser.parse_args()
    
    # 配置日志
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
    
    checker = HealthChecker(args.env)
    
    try:
        if args.watch:
            # 持续监控模式
            while True:
                results = checker.run_all_checks(args.detailed)
                
                if args.json:
                    import json
                    output = {
                        "timestamp": datetime.now().isoformat(),
                        "environment": args.env,
                        "results": [
                            {
                                "service": r.service,
                                "status": r.status,
                                "message": r.message,
                                "details": r.details,
                                "latency_ms": r.latency_ms
                            }
                            for r in results
                        ]
                    }
                    print(json.dumps(output, indent=2))
                else:
                    checker.print_results(results, args.detailed)
                
                time.sleep(args.watch)
        else:
            # 单次检查
            results = checker.run_all_checks(args.detailed)
            
            if args.json:
                import json
                output = {
                    "timestamp": datetime.now().isoformat(),
                    "environment": args.env,
                    "results": [
                        {
                            "service": r.service,
                            "status": r.status,
                            "message": r.message,
                            "details": r.details,
                            "latency_ms": r.latency_ms
                        }
                        for r in results
                    ]
                }
                print(json.dumps(output, indent=2))
            else:
                checker.print_results(results, args.detailed)
            
            # 设置退出码
            unhealthy_count = sum(1 for r in results if r.status == "unhealthy")
            sys.exit(1 if unhealthy_count > 0 else 0)
            
    except KeyboardInterrupt:
        logger.info("Health check interrupted by user")
        sys.exit(0)


if __name__ == "__main__":
    main()

