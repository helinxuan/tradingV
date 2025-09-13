#!/usr/bin/env python3
"""
交易系统快速启动脚本

使用方法：
python scripts/quick_start.py --env dev
"""

import os
import sys
import subprocess
import argparse
import time
from pathlib import Path
import structlog

# 添加项目根目录到路径
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

logger = structlog.get_logger()


def run_command(cmd: list, description: str, check: bool = True) -> bool:
    """运行命令"""
    logger.info(f"Running: {description}")
    
    try:
        result = subprocess.run(
            cmd,
            cwd=project_root,
            capture_output=True,
            text=True,
            timeout=60
        )
        
        if result.returncode == 0:
            logger.info(f"✅ {description} completed successfully")
            return True
        else:
            logger.error(f"❌ {description} failed",
                        stderr=result.stderr[:500] if result.stderr else "No error output")
            if check:
                return False
            
    except subprocess.TimeoutExpired:
        logger.error(f"❌ {description} timed out")
        return False
    except Exception as e:
        logger.error(f"❌ {description} failed with exception", error=str(e))
        return False
    
    return True


def quick_start(env: str = "dev"):
    """快速启动系统"""
    logger.info("=" * 60)
    logger.info(f"Trading System Quick Start - Environment: {env}")
    logger.info("=" * 60)
    
    steps = [
        {
            "cmd": [sys.executable, "init.py", "--env", env],
            "description": "System initialization",
            "required": True
        },
        {
            "cmd": [sys.executable, "scripts/health_check.py", "--env", env, "--quick"],
            "description": "Health check",
            "required": False
        },
        {
            "cmd": [sys.executable, "scripts/start_services.py", "--env", env, "--services", "clock"],
            "description": "Starting clock service",
            "required": True
        }
    ]
    
    for i, step in enumerate(steps, 1):
        logger.info(f"\nStep {i}/{len(steps)}: {step['description']}")
        
        success = run_command(step["cmd"], step["description"], step["required"])
        
        if not success and step["required"]:
            logger.error("Critical step failed, aborting startup")
            return False
        
        # 给服务一些启动时间
        if "start_services" in ' '.join(step["cmd"]):
            time.sleep(3)
    
    logger.info("\n" + "=" * 60)
    logger.info("Quick start completed!")
    logger.info("=" * 60)
    
    # 显示下一步
    print(f"""
下一步操作：

1. 查看系统状态：
   python scripts/health_check.py --env {env} --detailed

2. 启动更多服务：
   python scripts/start_services.py --env {env} --services tiger_collector,qlib_online

3. 查看服务状态：
   python scripts/start_services.py --env {env} --action status

4. 紧急停止（如需要）：
   python scripts/kill_switch.py --env {env} --action stop_all

配置说明：
- 编辑 configs/{env}.yaml 调整配置
- 查看 logs/ 目录中的日志文件
- 参考 docs/ARCHITECTURE.md 了解系统架构
""")
    
    return True


def main():
    """主函数"""
    parser = argparse.ArgumentParser(description="Trading System Quick Start")
    parser.add_argument(
        "--env",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment (default: dev)"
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
    
    try:
        success = quick_start(args.env)
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        logger.info("Quick start interrupted by user")
        sys.exit(1)


if __name__ == "__main__":
    main()

