"""Tiger API 配置管理"""
from typing import Optional
from pathlib import Path
from tigeropen.tiger_open_config import TigerOpenClientConfig
from tigeropen.common.consts import Language

from .base import EnvConfig


def create_tiger_client_config(env_config: Optional[EnvConfig] = None) -> TigerOpenClientConfig:
    """
    创建 Tiger Open API 客户端配置
    
    按照老虎开放平台文档使用配置文件方式
    """
    if env_config is None:
        env_config = EnvConfig()
    
    try:
        # 使用配置文件方式，推荐方式 - 按照老虎开放平台文档
        # 配置文件路径指向包含 tiger_openapi_token.properties 的目录
        props_path = env_config.tiger_config_props_path
        
        import structlog
        logger = structlog.get_logger()
        logger.info(f"Loading Tiger config from: {props_path}")
        
        # 创建客户端配置，指定props_path参数
        client_config = TigerOpenClientConfig(props_path=props_path)
        
        # 设置语言为中文
        client_config.language = Language.zh_CN
        
        # 设置超时时间
        client_config.timeout = 30
        
        # 设置重试配置
        client_config.retry_max_time = 60
        client_config.retry_max_tries = 3
        
        # 开发环境下启用调试日志
        if env_config.env == "dev":
            import logging
            client_config.log_level = logging.DEBUG
        
        logger.info("Tiger client config created successfully")
        return client_config
        
    except Exception as e:
        import structlog
        logger = structlog.get_logger()
        logger.error("Tiger配置文件加载失败", error=str(e), props_path=env_config.tiger_config_props_path)
        raise Exception(f"Tiger API配置失败: {str(e)}. 请检查 tiger_openapi_token.properties 文件是否存在于 {env_config.tiger_config_props_path} 目录中")


# 便利函数：获取默认配置
def get_default_tiger_config() -> TigerOpenClientConfig:
    """获取默认的 Tiger 客户端配置"""
    return create_tiger_client_config()


# 便利函数：验证配置
def validate_tiger_config(client_config: TigerOpenClientConfig) -> bool:
    """验证 Tiger 配置是否完整"""
    try:
        # 检查必需属性
        required_attrs = ['tiger_id', 'account']
        for attr in required_attrs:
            if not hasattr(client_config, attr) or not getattr(client_config, attr):
                return False
        
        # 检查私钥
        if not hasattr(client_config, 'private_key') or not client_config.private_key:
            return False
        
        return True
    except Exception:
        return False
