#!/usr/bin/env python3
"""
执行适配器启动器 - 统一的券商适配器入口
支持动态选择不同券商：Mock、Tiger、IB 等
"""

import argparse
import asyncio
import os
import sys
from typing import Optional, Dict, Any

# 添加项目根目录到路径
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

import structlog
from configs.base import TradingConfig
from services.execution.base_adapter import BaseExecutionAdapter
from monitoring import Observability, SLOConfig, setup_observability

logger = structlog.get_logger()


class AdapterFactory:
    """适配器工厂 - 根据配置创建对应的适配器实例"""
    
    @staticmethod
    def create_adapter(
        adapter_type: str, 
        config: TradingConfig, 
        port: int,
        observability: Optional[Observability] = None
    ) -> BaseExecutionAdapter:
        """
        创建适配器实例
        
        Args:
            adapter_type: 适配器类型 ('mock', 'tiger', 'ib')
            config: 交易配置
            port: 服务端口
            observability: 可观测性配置
            
        Returns:
            BaseExecutionAdapter: 适配器实例
        """
        adapter_type = adapter_type.lower()
        
        if adapter_type == 'mock':
            from services.execution.mock_adapter.mock_adapter import MockAdapter
            return MockAdapter(config, port, observability=observability)
            
        elif adapter_type == 'tiger':
            from services.execution.tiger_adapter.tiger_adapter import TigerAdapter
            return TigerAdapter(config, port, observability=observability)
            
        elif adapter_type == 'ib':
            from services.execution.ib_adapter.ib_adapter import IBAdapter
            return IBAdapter(config, port, observability=observability)
            
        else:
            raise ValueError(f"Unsupported adapter type: {adapter_type}")
    
    @staticmethod
    def get_available_adapters() -> Dict[str, str]:
        """获取可用的适配器列表"""
        return {
            'mock': 'Mock Adapter - 用于开发和测试',
            'tiger': 'Tiger Broker Adapter - 老虎证券',
            'ib': 'Interactive Brokers Adapter - 盈透证券'
        }
    
    @staticmethod
    def get_recommended_adapter(env: str) -> str:
        """根据环境推荐适配器"""
        recommendations = {
            'dev': 'mock',      # 开发环境推荐 Mock
            'paper': 'tiger',   # 纸盘推荐 Tiger 模拟模式
            'live': 'tiger'     # 实盘推荐 Tiger 真实模式
        }
        return recommendations.get(env, 'mock')


class AdapterLauncher:
    """适配器启动器"""
    
    def __init__(self, adapter_type: Optional[str] = None):
        self.adapter_type = adapter_type
        self.adapter: Optional[BaseExecutionAdapter] = None
    
    async def start(
        self, 
        env: str = 'dev',
        port: int = 8005,
        metrics_port: Optional[int] = None,
        verbose: bool = False
    ) -> None:
        """启动适配器"""
        
        # 加载配置
        config = TradingConfig.load()
        config.env.env = env
        
        # 确定适配器类型
        if not self.adapter_type:
            self.adapter_type = self._determine_adapter_type(env, config)
        
        logger.info("Starting execution adapter",
                   adapter_type=self.adapter_type,
                   env=env,
                   port=port)
        
        # 设置可观测性
        observability = self._setup_observability(
            env, port, metrics_port, verbose
        )
        
        # 创建适配器
        try:
            self.adapter = AdapterFactory.create_adapter(
                self.adapter_type, config, port, observability
            )
        except ImportError as e:
            logger.error(f"Failed to import adapter '{self.adapter_type}': {e}")
            logger.info("Available adapters:", 
                       adapters=list(AdapterFactory.get_available_adapters().keys()))
            raise
        
        # 启动适配器
        await self.adapter.start()
        
        logger.info("Execution adapter started successfully",
                   adapter_type=self.adapter_type,
                   service=self.adapter.adapter_name,
                   env=env,
                   port=port,
                   health_endpoint=f"http://localhost:{port}/health")
        
        if observability and observability.metrics_endpoint:
            logger.info("Prometheus metrics", 
                       endpoint=observability.metrics_endpoint)
        
        # 等待运行
        try:
            while True:
                await asyncio.sleep(1)
        except KeyboardInterrupt:
            logger.info("Shutting down adapter...")
        finally:
            if self.adapter:
                await self.adapter.stop()
    
    def _determine_adapter_type(self, env: str, config: TradingConfig) -> str:
        """智能确定适配器类型"""
        
        # 1. 检查环境变量
        env_adapter = os.getenv('TRADING_ADAPTER_TYPE')
        if env_adapter:
            logger.info(f"Using adapter from env var: {env_adapter}")
            return env_adapter.lower()
        
        # 2. 检查配置文件
        if hasattr(config, 'adapter') and hasattr(config.adapter, 'type'):
            logger.info(f"Using adapter from config: {config.adapter.type}")
            return config.adapter.type.lower()
        
        # 3. 使用环境推荐
        recommended = AdapterFactory.get_recommended_adapter(env)
        logger.info(f"Using recommended adapter for {env}: {recommended}")
        return recommended
    
    def _setup_observability(
        self, 
        env: str, 
        port: int, 
        metrics_port: Optional[int],
        verbose: bool
    ) -> Observability:
        """设置可观测性"""
        log_level = "DEBUG" if verbose else "INFO"
        actual_metrics_port = metrics_port or (port + 1000)
        
        return setup_observability(
            service_name=f"{self.adapter_type}_adapter",
            environment=env,
            log_level=log_level,
            metrics_port=actual_metrics_port,
            slo_config=SLOConfig(
                max_end_to_end_latency_seconds=1.5,
                max_consumer_lag_records=5,
            ),
        )


async def main():
    """主函数"""
    parser = argparse.ArgumentParser(
        description="Universal Execution Adapter Launcher",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # 启动 Mock Adapter (开发调试)
  python adapter_launcher.py --adapter mock --env dev
  
  # 启动 Tiger Adapter (纸盘交易)  
  python adapter_launcher.py --adapter tiger --env paper
  
  # 自动选择适配器 (根据环境推荐)
  python adapter_launcher.py --env dev
  
  # 查看可用适配器
  python adapter_launcher.py --list-adapters
        """
    )
    
    parser.add_argument(
        "--adapter", "-a",
        choices=list(AdapterFactory.get_available_adapters().keys()),
        help="Adapter type (if not specified, auto-determined by environment)"
    )
    parser.add_argument(
        "--env", "-e",
        choices=["dev", "paper", "live"],
        default="dev",
        help="Environment (default: dev)"
    )
    parser.add_argument(
        "--port", "-p",
        type=int,
        default=8005,
        help="HTTP port for health checks (default: 8005)"
    )
    parser.add_argument(
        "--metrics-port",
        type=int,
        help="Prometheus metrics port (default: port + 1000)"
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose logging"
    )
    parser.add_argument(
        "--list-adapters", "-l",
        action="store_true",
        help="List available adapters and exit"
    )
    
    args = parser.parse_args()
    
    # 列出可用适配器
    if args.list_adapters:
        print("\n📋 Available Execution Adapters:")
        for adapter_type, description in AdapterFactory.get_available_adapters().items():
            recommended = " (recommended)" if adapter_type == AdapterFactory.get_recommended_adapter(args.env) else ""
            print(f"  • {adapter_type}: {description}{recommended}")
        
        print(f"\n💡 Recommendation for {args.env} environment: {AdapterFactory.get_recommended_adapter(args.env)}")
        print(f"🔧 Auto-selection order: ENV_VAR -> CONFIG_FILE -> RECOMMENDATION")
        return
    
    # 启动适配器
    launcher = AdapterLauncher(args.adapter)
    
    try:
        await launcher.start(
            env=args.env,
            port=args.port, 
            metrics_port=args.metrics_port,
            verbose=args.verbose
        )
    except Exception as exc:
        logger.error("Failed to start adapter", error=str(exc), exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    asyncio.run(main())
