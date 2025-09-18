#!/usr/bin/env python3
"""
美股分钟级实盘交易系统 - 服务启动管理脚本

功能：
1. 按正确顺序启动所有服务
2. 服务依赖检查
3. 健康检查和重试机制
4. 优雅关闭处理
5. 日志管理和监控
"""

import os
import sys
import subprocess
import signal
import time
import argparse
import json
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from datetime import datetime
import psutil
import structlog
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# 添加项目根目录到 Python 路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from configs.base import EnvConfig

logger = structlog.get_logger()


@dataclass
class ServiceConfig:
    """服务配置"""

    name: str
    module_path: str
    port: int
    dependencies: List[str]
    startup_timeout: int = 30
    health_check_endpoint: Optional[str] = None
    env_vars: Dict[str, str] = None
    priority: int = 0  # 启动优先级，数字越小优先级越高
    startup_grace_period: int = 3
    health_check_retries: int = 10
    health_check_interval: float = 2.0
    health_check_timeout: float = 2.0


class ServiceManager:
    """服务管理器"""
    
    def __init__(self, env: str = "dev", verbose: bool = False):
        self.env = env
        self.verbose = verbose
        self.processes: Dict[str, subprocess.Popen] = {}
        self.services_config = self._init_services_config()
        self.shutdown_event = threading.Event()
        self.log_dir = project_root / "logs"
        self.log_dir.mkdir(exist_ok=True)
        
        # 注册信号处理
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info(f"ServiceManager initialized for environment: {env}")
    
    def _init_services_config(self) -> Dict[str, ServiceConfig]:
        """初始化服务配置"""
        return {
            "clock": ServiceConfig(
                name="Clock Service",
                module_path="services.clock.clock_service",
                port=8001,
                dependencies=[],
                priority=1,
                health_check_endpoint="http://localhost:8001/health",
                startup_grace_period=3,
                health_check_retries=20,
                health_check_interval=1.0,
                health_check_timeout=2.0,
            ),
            # "tiger_collector": ServiceConfig(
            #     name="Tiger Collector",
            #     module_path="services.data_collectors.tiger.tiger_collector",
            #     port=8002,
            #     dependencies=["clock"],
            #     priority=2,
            #     health_check_endpoint="http://localhost:8002/health"
            # ),
            "mock_data": ServiceConfig(
                name="Mock Data Generator",
                module_path="services.data_collectors.mock.mock_data_generator",
                port=8002,
                dependencies=["clock"],
                priority=2,
                health_check_endpoint=None,  # Mock服务没有HTTP端点
                startup_grace_period=3,
            ),
            "qlib_online": ServiceConfig(
                name="Qlib Online Service",
                module_path="services.qlib_online.qlib_online_service",
                port=8003,
                dependencies=["clock"],
                priority=3,
                health_check_endpoint="http://localhost:8003/health",
                startup_grace_period=10,
                health_check_retries=90,
                health_check_interval=2.0,
                health_check_timeout=5.0,
            ),
            "decision_engine": ServiceConfig(
                name="Decision Engine",
                module_path="services.decision.decision_engine",
                port=8004,
                dependencies=["qlib_online"],
                priority=4,
                health_check_endpoint="http://localhost:8004/health",
                startup_grace_period=5,
                health_check_retries=60,
                health_check_interval=2.0,
                health_check_timeout=5.0,
            ),
            "tiger_adapter": ServiceConfig(
                name="Tiger Adapter",
                module_path="services.execution.tiger_adapter.tiger_adapter",
                port=8005,
                dependencies=["decision_engine"],
                priority=5,
                health_check_endpoint="http://localhost:8005/health",
                startup_grace_period=5,
                health_check_retries=60,
                health_check_interval=2.0,
                health_check_timeout=5.0,
            )
        }
    
    def _signal_handler(self, signum, frame):
        """信号处理器"""
        logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        self.shutdown_event.set()
        self.stop_all()
        sys.exit(0)
    
    def check_prerequisites(self) -> bool:
        """检查前置条件"""
        logger.info("Checking prerequisites...")
        
        # 检查 Python 版本 - 放宽到3.9
        if sys.version_info < (3, 9):
            logger.error(f"Python 3.9+ required, current version: {sys.version}")
            return False
        
        # 检查环境配置文件
        env_file = project_root / ".env"
        if not env_file.exists():
            logger.error(".env file not found. Please run 'python init.py' first.")
            return False
        
        # 检查 Kafka 连接
        if not self._check_kafka():
            logger.warning("Kafka connection failed. Services may not work properly.")
            # 继续执行，因为可能是远程 Kafka
        
        # 检查 ClickHouse 连接
        if not self._check_clickhouse():
            logger.warning("ClickHouse connection failed. Services may not work properly.")
            # 继续执行，因为可能是远程 ClickHouse
        
        logger.info("✅ Prerequisites check completed")
        return True
    
    def _check_kafka(self) -> bool:
        """检查 Kafka 连接"""
        try:
            from kafka import KafkaProducer
            from dotenv import load_dotenv
            import os
            
            load_dotenv()
            
            bootstrap_servers = os.getenv('TRADING_KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
            
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000
            )
            producer.close()
            logger.info(f"✅ Kafka connection successful: {bootstrap_servers}")
            return True
        except Exception as e:
            logger.error(f"❌ Kafka connection failed: {e}")
            return False
    
    def _check_clickhouse(self) -> bool:
        """检查 ClickHouse 连接"""
        try:
            import requests
            from dotenv import load_dotenv
            import os
            
            load_dotenv()
            
            host = os.getenv('TRADING_CLICKHOUSE_HOST', 'localhost')
            port = os.getenv('TRADING_CLICKHOUSE_HTTP_PORT', '8124')
            user = os.getenv('TRADING_CLICKHOUSE_USER', 'default')
            password = os.getenv('TRADING_CLICKHOUSE_PASSWORD', '')
            
            url = f"http://{host}:{port}"
            response = requests.post(
                url,
                data="SELECT 1",
                auth=(user, password) if password else None,
                timeout=5
            )
            
            if response.status_code == 200:
                logger.info(f"✅ ClickHouse connection successful: {host}:{port}")
                return True
            else:
                raise Exception(f"HTTP {response.status_code}")
        except Exception as e:
            logger.error(f"❌ ClickHouse connection failed: {e}")
            return False
    
    def start_service(self, service_id: str) -> bool:
        """启动单个服务"""
        if service_id not in self.services_config:
            logger.error(f"Unknown service: {service_id}")
            return False
        
        config = self.services_config[service_id]
        logger.info(f"Starting {config.name}...")
        
        # 检查服务是否已经在运行
        if service_id in self.processes and self.processes[service_id].poll() is None:
            logger.warning(f"{config.name} is already running")
            return True
        
        # 检查依赖服务
        for dep in config.dependencies:
            if dep not in self.processes or self.processes[dep].poll() is not None:
                logger.error(f"{config.name} dependency '{dep}' is not running")
                return False

        if not self._ensure_port_available(config.port):
            logger.error(
                f"Port {config.port} is already in use and could not be released."
            )
            return False

        # 准备环境变量
        env = os.environ.copy()
        env['TRADING_ENV'] = self.env
        env['SERVICE_NAME'] = service_id
        env['SERVICE_PORT'] = str(config.port)
        if config.env_vars:
            env.update(config.env_vars)
        
        # 准备日志文件
        log_file = self.log_dir / f"{service_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log"
        
        try:
            # 启动服务进程
            cmd = [
                sys.executable,
                "-m",
                config.module_path,
                "--env", self.env,
                "--port", str(config.port)
            ]
            
            if self.verbose:
                logger.info(f"Executing: {' '.join(cmd)}")
            
            with open(log_file, 'w') as log_f:
                process = subprocess.Popen(
                    cmd,
                    env=env,
                    stdout=log_f,
                    stderr=subprocess.STDOUT,
                    cwd=str(project_root)
                )
            
            self.processes[service_id] = process

            # 等待服务启动
            time.sleep(max(0, config.startup_grace_period))

            # 检查进程是否还在运行
            if process.poll() is not None:
                logger.error(f"{config.name} failed to start. Check logs: {log_file}")
                return False

            # 健康检查
            if config.health_check_endpoint and not self._health_check(config):
                logger.warning(f"{config.name} started but health check failed")
                # 继续运行，因为服务可能需要更多时间初始化

            logger.info(f"✅ {config.name} started successfully (PID: {process.pid})")
            return True
            
        except Exception as e:
            logger.error(f"Failed to start {config.name}: {e}")
            return False
    
    def _health_check(self, config: ServiceConfig) -> bool:
        """服务健康检查"""
        if not config.health_check_endpoint:
            return True

        import requests

        retries = max(1, int(config.health_check_retries))

        for i in range(retries):
            try:
                response = requests.get(
                    config.health_check_endpoint,
                    timeout=config.health_check_timeout,
                )
                if response.status_code == 200:
                    return True
            except Exception as exc:
                if self.verbose:
                    logger.debug(
                        "Health check attempt failed",
                        service=config.name,
                        attempt=i + 1,
                        error=str(exc),
                    )

            if i < retries - 1:
                time.sleep(config.health_check_interval)

        return False

    def _find_processes_using_port(self, port: int) -> List[psutil.Process]:
        """查找占用指定端口的进程"""
        processes: Dict[int, psutil.Process] = {}

        try:
            for conn in psutil.net_connections(kind="inet"):
                if not conn.laddr:
                    continue
                if conn.laddr.port != port:
                    continue

                pid = conn.pid
                if not pid or pid == os.getpid():
                    continue

                try:
                    processes[pid] = psutil.Process(pid)
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    continue
        except Exception as exc:  # pragma: no cover - 仅记录日志
            logger.warning(
                "Failed to inspect network connections",
                port=port,
                error=str(exc),
            )

        return list(processes.values())

    def _ensure_port_available(self, port: int, wait_timeout: float = 5.0) -> bool:
        """确保端口可用，如被占用则强制释放"""

        offenders = self._find_processes_using_port(port)
        if not offenders:
            return True

        logger.warning(
            "Port already in use, attempting to terminate existing processes",
            port=port,
            offenders=[proc.pid for proc in offenders],
        )

        for proc in offenders:
            try:
                logger.warning(
                    "Terminating process occupying port",
                    port=port,
                    pid=proc.pid,
                    name=proc.name(),
                )
                proc.terminate()
            except psutil.NoSuchProcess:
                continue
            except psutil.AccessDenied as exc:
                logger.error(
                    "Access denied when terminating process",
                    port=port,
                    pid=proc.pid,
                    error=str(exc),
                )
                return False

        deadline = time.time() + wait_timeout
        for proc in offenders:
            try:
                remaining = max(0.0, deadline - time.time())
                if remaining > 0:
                    proc.wait(timeout=remaining)
            except (psutil.NoSuchProcess, psutil.TimeoutExpired):
                pass

        still_running = self._find_processes_using_port(port)
        for proc in still_running:
            try:
                logger.warning(
                    "Force killing process occupying port",
                    port=port,
                    pid=proc.pid,
                    name=proc.name(),
                )
                proc.kill()
                proc.wait(timeout=3)
            except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.TimeoutExpired) as exc:
                logger.error(
                    "Failed to force kill process",
                    port=port,
                    pid=proc.pid,
                    error=str(exc),
                )

        if self._find_processes_using_port(port):
            logger.error("Unable to release port", port=port)
            return False

        # 等待端口彻底释放
        time.sleep(0.2)
        logger.info("Port released", port=port)
        return True
    
    def stop_service(self, service_id: str, timeout: int = 10) -> bool:
        """停止单个服务"""
        if service_id not in self.processes:
            logger.warning(f"Service {service_id} is not running")
            return True
        
        process = self.processes[service_id]
        if process.poll() is not None:
            logger.info(f"Service {service_id} already stopped")
            del self.processes[service_id]
            return True
        
        config = self.services_config[service_id]
        logger.info(f"Stopping {config.name} (PID: {process.pid})...")
        
        try:
            # 发送 SIGTERM 信号
            process.terminate()
            
            # 等待进程优雅退出
            try:
                process.wait(timeout=timeout)
                logger.info(f"✅ {config.name} stopped gracefully")
            except subprocess.TimeoutExpired:
                # 强制终止
                logger.warning(f"Force killing {config.name}")
                process.kill()
                process.wait()
                logger.info(f"✅ {config.name} force stopped")
            
            del self.processes[service_id]
            return True
            
        except Exception as e:
            logger.error(f"Failed to stop {config.name}: {e}")
            return False
    
    def start_all(self, services: Optional[List[str]] = None) -> bool:
        """启动所有服务"""
        logger.info("=" * 50)
        logger.info("Starting Trading System Services")
        logger.info("=" * 50)
        
        # 确定要启动的服务
        if services:
            service_list = services
        else:
            # 按优先级排序
            service_list = sorted(
                self.services_config.keys(),
                key=lambda x: self.services_config[x].priority
            )
        
        # 启动服务
        success_count = 0
        failed_services = []
        
        for service_id in service_list:
            if self.shutdown_event.is_set():
                logger.info("Shutdown requested, stopping startup process")
                break
            
            if self.start_service(service_id):
                success_count += 1
            else:
                failed_services.append(service_id)
                logger.error(f"Failed to start {service_id}, continuing with other services...")
        
        # 打印启动结果
        logger.info("\n" + "=" * 50)
        logger.info(f"Startup Summary: {success_count}/{len(service_list)} services started")
        
        if failed_services:
            logger.error(f"Failed services: {', '.join(failed_services)}")
        
        if success_count == len(service_list):
            logger.info("✅ All services started successfully!")
            self._print_service_status()
            return True
        else:
            logger.warning("⚠️ Some services failed to start")
            return False
    
    def stop_all(self) -> bool:
        """停止所有服务"""
        logger.info("Stopping all services...")
        
        # 按优先级逆序停止
        service_list = sorted(
            self.processes.keys(),
            key=lambda x: self.services_config[x].priority,
            reverse=True
        )
        
        for service_id in service_list:
            self.stop_service(service_id)
        
        logger.info("✅ All services stopped")
        return True
    
    def restart_service(self, service_id: str) -> bool:
        """重启服务"""
        logger.info(f"Restarting {service_id}...")
        
        if self.stop_service(service_id):
            time.sleep(2)
            return self.start_service(service_id)
        
        return False
    
    def _print_service_status(self):
        """打印服务状态"""
        logger.info("\nService Status:")
        logger.info("-" * 40)
        
        for service_id, config in self.services_config.items():
            if service_id in self.processes:
                process = self.processes[service_id]
                if process.poll() is None:
                    status = f"✅ Running (PID: {process.pid})"
                else:
                    status = "❌ Stopped"
            else:
                status = "⭕ Not started"
            
            logger.info(f"{config.name:20} {status}")
    
    def monitor_services(self, interval: int = 5):
        """监控服务状态"""
        logger.info(f"Starting service monitor (interval: {interval}s)")
        
        while not self.shutdown_event.is_set():
            dead_services = []
            
            for service_id, process in list(self.processes.items()):
                if process.poll() is not None:
                    config = self.services_config[service_id]
                    logger.error(f"{config.name} crashed (exit code: {process.returncode})")
                    dead_services.append(service_id)
            
            # 自动重启崩溃的服务
            for service_id in dead_services:
                del self.processes[service_id]
                logger.info(f"Auto-restarting {service_id}...")
                self.start_service(service_id)
            
            time.sleep(interval)
    
    def tail_logs(self, service_id: str, lines: int = 50):
        """查看服务日志"""
        log_files = list(self.log_dir.glob(f"{service_id}_*.log"))
        if not log_files:
            logger.error(f"No log files found for {service_id}")
            return
        
        # 获取最新的日志文件
        latest_log = max(log_files, key=lambda f: f.stat().st_mtime)
        
        # 使用 tail 命令显示日志
        subprocess.run(["tail", "-n", str(lines), str(latest_log)])


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Service Manager")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment to run services (default: dev)"
    )
    parser.add_argument(
        "--services",
        nargs="+",
        help="Specific services to start (default: all)"
    )
    parser.add_argument(
        "--action",
        choices=["start", "stop", "restart", "status", "monitor", "logs"],
        default="start",
        help="Action to perform (default: start)"
    )
    parser.add_argument(
        "--service",
        help="Specific service for restart/logs action"
    )
    parser.add_argument(
        "--monitor-interval",
        type=int,
        default=5,
        help="Monitor interval in seconds (default: 5)"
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
    
    # 创建服务管理器
    manager = ServiceManager(env=args.env, verbose=args.verbose)
    
    # 执行操作
    if args.action == "start":
        if not manager.check_prerequisites():
            logger.error("Prerequisites check failed")
            sys.exit(1)
        
        if manager.start_all(services=args.services):
            logger.info("\n✅ System ready for trading!")
            logger.info("Press Ctrl+C to stop all services")
            
            # 启动监控线程
            monitor_thread = threading.Thread(
                target=manager.monitor_services,
                args=(args.monitor_interval,),
                daemon=True
            )
            monitor_thread.start()
            
            # 等待退出信号
            try:
                while not manager.shutdown_event.is_set():
                    time.sleep(1)
            except KeyboardInterrupt:
                pass
        else:
            sys.exit(1)
    
    elif args.action == "stop":
        manager.stop_all()
    
    elif args.action == "restart":
        if args.service:
            manager.restart_service(args.service)
        else:
            manager.stop_all()
            time.sleep(2)
            manager.start_all(services=args.services)
    
    elif args.action == "status":
        manager._print_service_status()
    
    elif args.action == "monitor":
        manager.monitor_services(interval=args.monitor_interval)
    
    elif args.action == "logs":
        if not args.service:
            logger.error("Please specify a service with --service")
            sys.exit(1)
        manager.tail_logs(args.service)
    
    else:
        logger.error(f"Unknown action: {args.action}")
        sys.exit(1)


if __name__ == "__main__":
    main()