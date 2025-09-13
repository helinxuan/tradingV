#!/usr/bin/env python3
"""
交易系统紧急停止开关 (Kill Switch)

使用方法：
python scripts/kill_switch.py --action stop_all        # 停止所有交易
python scripts/kill_switch.py --action cancel_all     # 取消所有订单
python scripts/kill_switch.py --action flatten_all    # 平仓所有持仓
python scripts/kill_switch.py --action emergency      # 紧急模式：取消订单+平仓+停止服务
"""

import os
import sys
import argparse
import signal
from pathlib import Path
from typing import Dict, List, Optional
from datetime import datetime
import yaml
import structlog
import psutil

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

logger = structlog.get_logger()


class KillSwitch:
    """紧急停止开关"""
    
    def __init__(self, env: str = "dev"):
        self.env = env
        self.project_root = project_root
        
        # 加载配置
        config_file = self.project_root / "configs" / f"{env}.yaml"
        with open(config_file, 'r', encoding='utf-8') as f:
            self.config = yaml.safe_load(f)
        
        # 记录操作日志
        self.log_file = self.project_root / "logs" / f"kill_switch_{env}.log"
        self.log_file.parent.mkdir(exist_ok=True)
        
        logger.info("Kill switch initialized", env=env)
    
    def _log_action(self, action: str, details: str = ""):
        """记录操作到日志文件"""
        timestamp = datetime.now().isoformat()
        log_entry = f"{timestamp} | {action} | {details}\n"
        
        with open(self.log_file, "a", encoding='utf-8') as f:
            f.write(log_entry)
        
        logger.info("Action logged", action=action, details=details)
    
    def send_emergency_message(self, action: str, reason: str = "Manual trigger"):
        """发送紧急停止消息到 Kafka"""
        try:
            from infrastructure.kafka.producer import SyncProducer
            from configs.base import TradingConfig
            
            config = TradingConfig.load()
            producer = SyncProducer(config)
            
            message = {
                "action": action,
                "reason": reason,
                "timestamp": datetime.utcnow().isoformat(),
                "env": self.env,
                "triggered_by": "kill_switch"
            }
            
            producer.send_message(
                topic="admin.v1",
                payload=message,
                key=f"emergency_{action}",
                source="kill_switch"
            )
            
            producer.close()
            logger.info("Emergency message sent", action=action)
            
        except Exception as e:
            logger.error("Failed to send emergency message", error=str(e))
    
    def cancel_all_orders(self) -> bool:
        """取消所有订单"""
        logger.warning("🚨 CANCELING ALL ORDERS")
        
        try:
            # 发送取消所有订单的消息
            self.send_emergency_message("cancel_all_orders", "Kill switch activated")
            
            # 记录操作
            self._log_action("CANCEL_ALL_ORDERS", "Emergency cancellation triggered")
            
            logger.info("✅ All orders cancellation message sent")
            return True
            
        except Exception as e:
            logger.error("❌ Failed to cancel orders", error=str(e))
            return False
    
    def flatten_all_positions(self) -> bool:
        """平仓所有持仓"""
        logger.warning("🚨 FLATTENING ALL POSITIONS")
        
        try:
            # 发送平仓所有持仓的消息
            self.send_emergency_message("flatten_all_positions", "Kill switch activated")
            
            # 记录操作
            self._log_action("FLATTEN_ALL_POSITIONS", "Emergency flattening triggered")
            
            logger.info("✅ All positions flattening message sent")
            return True
            
        except Exception as e:
            logger.error("❌ Failed to flatten positions", error=str(e))
            return False
    
    def stop_all_services(self) -> bool:
        """停止所有交易服务"""
        logger.warning("🚨 STOPPING ALL SERVICES")
        
        try:
            # 查找正在运行的交易服务进程
            killed_processes = []
            
            # 服务端口列表
            service_ports = [8001, 8002, 8003, 8004, 8005]
            
            for proc in psutil.process_iter(['pid', 'name', 'cmdline', 'connections']):
                try:
                    # 检查是否是 Python 进程
                    if proc.info['name'] and 'python' in proc.info['name'].lower():
                        cmdline = ' '.join(proc.info['cmdline'] or [])
                        
                        # 检查是否是交易系统服务
                        if any(service in cmdline for service in [
                            'clock_service', 'tiger_collector', 'qlib_online',
                            'decision_engine', 'tiger_adapter'
                        ]):
                            logger.info(f"Killing process {proc.info['pid']}: {cmdline[:100]}")
                            proc.terminate()
                            killed_processes.append(proc.info['pid'])
                        
                        # 或者检查端口占用
                        elif proc.info['connections']:
                            for conn in proc.info['connections']:
                                if hasattr(conn, 'laddr') and conn.laddr and conn.laddr.port in service_ports:
                                    logger.info(f"Killing process {proc.info['pid']} (port {conn.laddr.port})")
                                    proc.terminate()
                                    killed_processes.append(proc.info['pid'])
                                    break
                
                except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):
                    pass
            
            # 等待进程结束，必要时强制杀死
            import time
            time.sleep(2)
            
            for pid in killed_processes:
                try:
                    proc = psutil.Process(pid)
                    if proc.is_running():
                        logger.warning(f"Force killing process {pid}")
                        proc.kill()
                except psutil.NoSuchProcess:
                    pass
            
            # 记录操作
            self._log_action("STOP_ALL_SERVICES", f"Killed {len(killed_processes)} processes")
            
            logger.info(f"✅ Stopped {len(killed_processes)} service processes")
            return True
            
        except Exception as e:
            logger.error("❌ Failed to stop services", error=str(e))
            return False
    
    def disable_trading(self) -> bool:
        """禁用交易"""
        logger.warning("🚨 DISABLING TRADING")
        
        try:
            # 发送禁用交易的消息
            self.send_emergency_message("disable_trading", "Kill switch activated")
            
            # 记录操作
            self._log_action("DISABLE_TRADING", "Trading disabled via kill switch")
            
            logger.info("✅ Trading disabled")
            return True
            
        except Exception as e:
            logger.error("❌ Failed to disable trading", error=str(e))
            return False
    
    def emergency_shutdown(self) -> bool:
        """紧急关闭：执行所有停止操作"""
        logger.critical("🚨🚨🚨 EMERGENCY SHUTDOWN INITIATED 🚨🚨🚨")
        
        success = True
        
        # 1. 禁用交易
        if not self.disable_trading():
            success = False
        
        # 2. 取消所有订单
        if not self.cancel_all_orders():
            success = False
        
        # 等待订单取消
        import time
        time.sleep(3)
        
        # 3. 平仓所有持仓
        if not self.flatten_all_positions():
            success = False
        
        # 等待平仓执行
        time.sleep(5)
        
        # 4. 停止所有服务
        if not self.stop_all_services():
            success = False
        
        # 记录紧急关闭
        self._log_action("EMERGENCY_SHUTDOWN", f"Emergency shutdown completed, success: {success}")
        
        if success:
            logger.info("✅ Emergency shutdown completed successfully")
        else:
            logger.error("❌ Emergency shutdown completed with errors")
        
        return success
    
    def get_system_status(self) -> Dict:
        """获取系统当前状态"""
        try:
            from scripts.health_check import HealthChecker
            
            health_checker = HealthChecker(self.env)
            results = health_checker.run_all_checks(detailed=True)
            
            # 统计状态
            status = {
                "timestamp": datetime.now().isoformat(),
                "environment": self.env,
                "services": {},
                "overall_status": "unknown"
            }
            
            healthy_count = 0
            total_count = 0
            
            for result in results:
                if result.service.startswith("service_"):
                    service_name = result.service.replace("service_", "")
                    status["services"][service_name] = {
                        "status": result.status,
                        "message": result.message
                    }
                    
                    if result.status == "healthy":
                        healthy_count += 1
                    total_count += 1
            
            # 确定整体状态
            if total_count == 0:
                status["overall_status"] = "no_services"
            elif healthy_count == 0:
                status["overall_status"] = "all_stopped"
            elif healthy_count == total_count:
                status["overall_status"] = "all_running"
            else:
                status["overall_status"] = "partial"
            
            return status
            
        except Exception as e:
            logger.error("Failed to get system status", error=str(e))
            return {
                "timestamp": datetime.now().isoformat(),
                "environment": self.env,
                "error": str(e),
                "overall_status": "error"
            }
    
    def show_recent_actions(self, count: int = 10):
        """显示最近的操作记录"""
        try:
            if not self.log_file.exists():
                print("No action history found.")
                return
            
            with open(self.log_file, "r", encoding='utf-8') as f:
                lines = f.readlines()
            
            recent_lines = lines[-count:] if len(lines) > count else lines
            
            print(f"\nRecent Kill Switch Actions (last {len(recent_lines)}):")
            print("-" * 80)
            
            for line in recent_lines:
                parts = line.strip().split(" | ")
                if len(parts) >= 3:
                    timestamp = parts[0]
                    action = parts[1]
                    details = " | ".join(parts[2:])
                    print(f"{timestamp} | {action:<20} | {details}")
            
            print("-" * 80)
            
        except Exception as e:
            logger.error("Failed to show action history", error=str(e))


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Kill Switch")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment (default: dev)"
    )
    parser.add_argument(
        "--action",
        choices=["cancel_all", "flatten_all", "stop_all", "disable_trading", "emergency", "status", "history"],
        required=True,
        help="Action to perform"
    )
    parser.add_argument(
        "--reason",
        type=str,
        default="Manual trigger",
        help="Reason for the action"
    )
    parser.add_argument(
        "--confirm",
        action="store_true",
        help="Skip confirmation prompt (use with caution)"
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
    
    kill_switch = KillSwitch(args.env)
    
    # 状态查询不需要确认
    if args.action == "status":
        status = kill_switch.get_system_status()
        print(f"\nSystem Status - Environment: {args.env}")
        print("=" * 50)
        print(f"Overall Status: {status['overall_status']}")
        print(f"Timestamp: {status['timestamp']}")
        
        if "services" in status:
            print("\nServices:")
            for service, info in status["services"].items():
                icon = "🟢" if info["status"] == "healthy" else "🔴"
                print(f"  {icon} {service}: {info['status']} - {info['message']}")
        
        return
    
    # 历史记录不需要确认
    if args.action == "history":
        kill_switch.show_recent_actions()
        return
    
    # 危险操作需要确认
    if not args.confirm and args.env in ["paper", "live"]:
        print(f"\n🚨 WARNING: You are about to perform '{args.action}' in '{args.env}' environment!")
        print(f"Reason: {args.reason}")
        print("\nThis action may:")
        
        if args.action == "cancel_all":
            print("- Cancel all pending orders")
        elif args.action == "flatten_all":
            print("- Close all open positions")
        elif args.action == "stop_all":
            print("- Stop all trading services")
        elif args.action == "disable_trading":
            print("- Disable all trading activities")
        elif args.action == "emergency":
            print("- Cancel all orders")
            print("- Close all positions")
            print("- Stop all services")
        
        confirmation = input("\nType 'CONFIRM' to proceed: ")
        if confirmation != "CONFIRM":
            print("Action cancelled.")
            return
    
    # 执行操作
    success = False
    
    try:
        if args.action == "cancel_all":
            success = kill_switch.cancel_all_orders()
        elif args.action == "flatten_all":
            success = kill_switch.flatten_all_positions()
        elif args.action == "stop_all":
            success = kill_switch.stop_all_services()
        elif args.action == "disable_trading":
            success = kill_switch.disable_trading()
        elif args.action == "emergency":
            success = kill_switch.emergency_shutdown()
        
        sys.exit(0 if success else 1)
        
    except KeyboardInterrupt:
        logger.info("Operation interrupted by user")
        sys.exit(1)
    except Exception as e:
        logger.error("Kill switch operation failed", error=str(e))
        sys.exit(1)


if __name__ == "__main__":
    main()

