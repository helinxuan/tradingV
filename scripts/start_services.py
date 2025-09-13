#!/usr/bin/env python3
"""
交易系统服务启动脚本

使用方法：
python scripts/start_services.py --env dev
python scripts/start_services.py --env dev --services clock,tiger_collector
"""

import os
import sys
import subprocess
import argparse
import time
import signal
from pathlib import Path
from typing import List, Dict, Optional
import yaml
import structlog
import psutil

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

logger = structlog.get_logger()


class ServiceManager:
    """服务管理器"""
    
    def __init__(self, env: str = "dev"):
        self.env = env
        self.project_root = project_root
        self.processes: Dict[str, subprocess.Popen] = {}
        self.running = True
        
        # 加载配置
        config_file = self.project_root / "configs" / f"{env}.yaml"
        with open(config_file, 'r', encoding='utf-8') as f:
            self.config = yaml.safe_load(f)
        
        # 服务配置
        self.services = {
            "clock": {
                "module": "services.clock.clock_service",
                "port": self.config['services']['clock']['port'],
                "description": "权威时钟服务",
                "priority": 1
            },
            "tiger_collector": {
                "module": "services.data_collectors.tiger.tiger_collector",
                "port": self.config['services']['tiger_collector']['port'],
                "description": "Tiger API 数据采集器",
                "priority": 2
            },
            "qlib_online": {
                "module": "services.qlib_online.qlib_online_service",
                "port": self.config['services']['qlib_online']['port'],
                "description": "Qlib 在线推理服务",
                "priority": 3
            },
            "decision_engine": {
                "module": "services.decision.decision_engine",
                "port": self.config['services']['decision_engine']['port'],
                "description": "风控决策引擎",
                "priority": 4
            },
            "tiger_adapter": {
                "module": "services.execution.tiger_adapter.tiger_adapter",
                "port": self.config['services']['tiger_adapter']['port'],
                "description": "Tiger 券商适配器",
                "priority": 5
            }
        }
        
        # 注册信号处理
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
        
        logger.info("Service manager initialized", env=env)
    
    def _signal_handler(self, signum, frame):
        """信号处理器"""
        logger.info("Received signal, shutting down services...", signal=signum)
        self.running = False
        self.stop_all_services()
        sys.exit(0)
    
    def check_dependencies(self) -> bool:
        """检查依赖服务"""
        logger.info("Checking dependencies...")
        
        # 检查 Kafka
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=self.config['kafka']['bootstrap_servers'],
                timeout_ms=5000
            )
            producer.close()
            logger.info("✅ Kafka connection successful")
        except Exception as e:
            logger.error("❌ Kafka connection failed", error=str(e))
            return False
        
        # 检查 ClickHouse
        try:
            import requests
            ch_host = self.config['clickhouse']['host']
            ch_port = self.config['clickhouse'].get('http_port', 8124)
            ch_user = self.config['clickhouse']['user']
            ch_password = self.config['clickhouse']['password']
            
            response = requests.post(
                f"http://{ch_host}:{ch_port}",
                data="SELECT 1",
                auth=(ch_user, ch_password),
                timeout=5
            )
            
            if response.status_code == 200:
                logger.info("✅ ClickHouse connection successful")
            else:
                raise Exception(f"HTTP {response.status_code}")
        except Exception as e:
            logger.error("❌ ClickHouse connection failed", error=str(e))
            return False
        
        return True
    
    def start_service(self, service_name: str) -> bool:
        """启动单个服务"""
        if service_name not in self.services:
            logger.error(f"Unknown service: {service_name}")
            return False
        
        if service_name in self.processes:
            logger.warning(f"Service {service_name} already running")
            return True
        
        service_config = self.services[service_name]
        module_path = service_config['module']
        
        # 构建启动命令
        python_path = sys.executable
        cmd = [
            python_path, "-m", module_path
        ]
        
        # 设置环境变量
        env = os.environ.copy()
        env['TRADING_ENV'] = self.env
        env['PYTHONPATH'] = str(self.project_root)
        
        try:
            logger.info(f"Starting {service_name}...", 
                       module=module_path,
                       port=service_config['port'])
            
            # 启动进程
            process = subprocess.Popen(
                cmd,
                cwd=self.project_root,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                universal_newlines=True
            )
            
            # 等待一会检查进程是否正常启动
            time.sleep(2)
            
            if process.poll() is None:
                self.processes[service_name] = process
                logger.info(f"✅ {service_name} started successfully", 
                           pid=process.pid)
                return True
            else:
                # 进程启动失败，获取错误信息
                stdout, stderr = process.communicate()
                logger.error(f"❌ {service_name} failed to start",
                           stdout=stdout[:500],
                           stderr=stderr[:500])
                return False
                
        except Exception as e:
            logger.error(f"Failed to start {service_name}", error=str(e))
            return False
    
    def stop_service(self, service_name: str) -> bool:
        """停止单个服务"""
        if service_name not in self.processes:
            logger.warning(f"Service {service_name} not running")
            return True
        
        process = self.processes[service_name]
        
        try:
            logger.info(f"Stopping {service_name}...")
            
            # 发送 SIGTERM
            process.terminate()
            
            # 等待进程结束
            try:
                process.wait(timeout=10)
                logger.info(f"✅ {service_name} stopped gracefully")
            except subprocess.TimeoutExpired:
                # 强制杀死进程
                logger.warning(f"Force killing {service_name}...")
                process.kill()
                process.wait()
                logger.info(f"✅ {service_name} killed")
            
            del self.processes[service_name]
            return True
            
        except Exception as e:
            logger.error(f"Failed to stop {service_name}", error=str(e))
            return False
    
    def start_services(self, service_names: Optional[List[str]] = None) -> bool:
        """启动服务"""
        if service_names is None:
            service_names = list(self.services.keys())
        
        # 按优先级排序
        service_names.sort(key=lambda s: self.services[s]['priority'])
        
        success_count = 0
        for service_name in service_names:
            if self.start_service(service_name):
                success_count += 1
                # 服务间启动间隔
                time.sleep(3)
            else:
                logger.error(f"Failed to start {service_name}, stopping...")
                break
        
        logger.info(f"Started {success_count}/{len(service_names)} services")
        return success_count == len(service_names)
    
    def stop_all_services(self):
        """停止所有服务"""
        logger.info("Stopping all services...")
        
        # 按优先级倒序停止
        service_names = list(self.processes.keys())
        service_names.sort(key=lambda s: self.services[s]['priority'], reverse=True)
        
        for service_name in service_names:
            self.stop_service(service_name)
    
    def get_service_status(self) -> Dict[str, Dict]:
        """获取服务状态"""
        status = {}
        
        for service_name, service_config in self.services.items():
            if service_name in self.processes:
                process = self.processes[service_name]
                status[service_name] = {
                    "status": "running" if process.poll() is None else "stopped",
                    "pid": process.pid,
                    "port": service_config['port'],
                    "description": service_config['description']
                }
            else:
                status[service_name] = {
                    "status": "stopped",
                    "pid": None,
                    "port": service_config['port'],
                    "description": service_config['description']
                }
        
        return status
    
    def monitor_services(self):
        """监控服务状态"""
        logger.info("Starting service monitoring...")
        
        while self.running:
            try:
                # 检查每个服务
                dead_services = []
                for service_name, process in self.processes.items():
                    if process.poll() is not None:
                        logger.error(f"Service {service_name} died", pid=process.pid)
                        dead_services.append(service_name)
                
                # 清理死掉的服务
                for service_name in dead_services:
                    del self.processes[service_name]
                
                # 打印状态
                status = self.get_service_status()
                running_count = sum(1 for s in status.values() if s['status'] == 'running')
                logger.info(f"Service status: {running_count}/{len(status)} running")
                
                time.sleep(30)  # 30秒检查一次
                
            except KeyboardInterrupt:
                break
            except Exception as e:
                logger.error("Monitor error", error=str(e))
                time.sleep(5)


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Service Manager")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment (default: dev)"
    )
    parser.add_argument(
        "--services",
        type=str,
        help="Comma-separated list of services to start (default: all)"
    )
    parser.add_argument(
        "--action",
        choices=["start", "stop", "restart", "status"],
        default="start",
        help="Action to perform (default: start)"
    )
    parser.add_argument(
        "--monitor",
        action="store_true",
        help="Monitor services after starting"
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
    
    # 创建服务管理器
    manager = ServiceManager(args.env)
    
    # 解析服务列表
    service_names = None
    if args.services:
        service_names = [s.strip() for s in args.services.split(',')]
    
    try:
        if args.action == "start":
            logger.info("=" * 50)
            logger.info(f"Starting Trading System - Environment: {args.env}")
            logger.info("=" * 50)
            
            # 检查依赖
            if not manager.check_dependencies():
                logger.error("Dependencies check failed")
                sys.exit(1)
            
            # 启动服务
            if manager.start_services(service_names):
                logger.info("All services started successfully!")
                
                if args.monitor:
                    manager.monitor_services()
                else:
                    try:
                        while True:
                            time.sleep(1)
                    except KeyboardInterrupt:
                        pass
            else:
                logger.error("Failed to start services")
                sys.exit(1)
        
        elif args.action == "stop":
            manager.stop_all_services()
        
        elif args.action == "status":
            status = manager.get_service_status()
            print("\nService Status:")
            print("-" * 80)
            for name, info in status.items():
                status_icon = "🟢" if info['status'] == 'running' else "🔴"
                print(f"{status_icon} {name:<20} {info['status']:<10} "
                      f"PID: {info['pid'] or 'N/A':<8} Port: {info['port']}")
            print("-" * 80)
        
    except KeyboardInterrupt:
        logger.info("Interrupted by user")
    finally:
        manager.stop_all_services()


if __name__ == "__main__":
    main()

