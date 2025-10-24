"""
基础配置定义

环境要求:
- Python 3.9.10 (推荐)
- Kafka 3.6+ (KRaft 模式)
- ClickHouse 23.8+
- Tiger Trade API 账户
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional, Any
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings
import os
from pathlib import Path
# Tiger 相关导入移至 tiger_config.py


class EnvConfig(BaseSettings):
    """环境配置"""
    env: str = Field("dev", description="运行环境: dev/paper/live")

    # Kafka - dev环境配置
    kafka_bootstrap_servers: str = Field("192.168.0.3:9094")
    kafka_group_id_prefix: str = Field("trading")
    kafka_auto_offset_reset: str = Field("latest")
    
    # ClickHouse - dev环境配置
    clickhouse_host: str = Field("192.168.0.3")
    clickhouse_port: int = Field(9000)
    clickhouse_http_port: int = Field(8124)  # HTTP端口
    clickhouse_database: str = Field("trading")  # 统一数据库，包含所有业务表
    clickhouse_user: str = Field("default")
    clickhouse_password: str = Field("123456")

    # Redis - 实时缓存
    redis_host: str = Field("127.0.0.1", description="Redis 主机地址")
    redis_port: int = Field(6379, description="Redis 端口")
    redis_db: int = Field(0, description="Redis 数据库索引")
    redis_password: str = Field("", description="Redis 认证密码")
    redis_ssl: bool = Field(False, description="是否启用 Redis SSL/TLS")

    # 默认账户/用户信息
    default_account_id: str = Field(
        "paper_account",
        description="默认交易账户ID，用于无显式账户配置时的回退",
    )
    default_user_id: str = Field(
        "quant_user",
        description="默认用户ID/所属人标识",
    )
    
    # Tiger API - 保留用于兼容性，实际使用配置文件
    tiger_app_key: str = Field("", description="Tiger App Key")
    tiger_app_secret: str = Field("", description="Tiger App Secret")  
    tiger_private_key_path: str = Field("", description="Tiger私钥路径")
    tiger_account: str = Field("", description="Tiger账户")
    tiger_sandbox: bool = Field(True, description="是否使用沙箱环境")
    
    # Tiger OpenAPI 配置文件路径
    tiger_config_props_path: str = Field(
        default_factory=lambda: str(Path(__file__).parent),
        description="Tiger OpenAPI 配置文件路径"
    )
    
    class Config:
        env_file = ".env"
        env_prefix = "TRADING_"


@dataclass
class KafkaTopics:
    """Kafka Topic 定义"""
    # 核心 Topics
    clock: str = "clock.{env}.v1"
    market: str = "market.{env}.v1"
    features: str = "features.{env}.v1"
    signals: str = "signals.{env}.v1.{strategy}"
    orders: str = "orders.unified.{env}.v1.core"
    fills: str = "fills.{env}.v1.core"
    positions: str = "positions.{env}.v1.core"
    account: str = "account.{env}.v1.core"
    risk: str = "risk.{env}.v1.events"
    
    # 管理 Topics
    admin: str = "admin.v1"
    monitor: str = "monitor.v1"
    dlq: str = "dlq.v1.{service}"
    schema_changelog: str = "schema-changelog.v1"
    
    def format(self, env: str, **kwargs) -> str:
        """格式化 topic 名称"""
        return self.__dict__.get(kwargs.get('topic_type', 'market')).format(
            env=env, **kwargs
        )


@dataclass
class MessageEnvelope:
    """标准消息信封"""
    schema_ver: str = "1.0.0"
    trace_id: str = ""
    env: str = "dev"
    is_replay: bool = False
    source: str = ""
    event_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    ingest_time: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    payload: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典"""
        return {
            "schema_ver": self.schema_ver,
            "trace_id": self.trace_id,
            "env": self.env,
            "is_replay": self.is_replay,
            "source": self.source,
            "event_time": self.event_time.isoformat(),
            "ingest_time": self.ingest_time.isoformat(),
            "payload": self.payload
        }


class ServiceConfig(BaseModel):
    """服务基础配置"""
    name: str
    version: str = "1.0.0"
    env: str = "dev"
    log_level: str = "INFO"
    metrics_port: int = 8000
    health_check_port: int = 8001
    
    # 重试配置
    retry_max_attempts: int = 3
    retry_backoff_seconds: int = 1
    
    # 超时配置
    request_timeout_seconds: int = 30
    connection_timeout_seconds: int = 10


class MarketConfig(BaseModel):
    """市场配置"""
    market_open: str = "09:30"
    market_close: str = "16:00"
    timezone: str = "America/New_York"
    trading_days_api: str = "https://api.tigerbrokers.com/calendar"
    
    # 交易限制
    min_price: float = 0.01
    max_price: float = 10000.0
    min_volume: int = 1
    max_volume: int = 1000000


class RiskConfig(BaseModel):
    """风控配置"""
    # 仓位限制
    max_position_single: float = 0.2  # 单股最大仓位
    max_position_total: float = 0.95  # 总仓位上限
    max_leverage: float = 1.0  # 最大杠杆
    
    # 止损配置
    stop_loss_pct: float = 0.05  # 止损比例
    max_drawdown_pct: float = 0.10  # 最大回撤
    
    # 频率限制
    max_orders_per_minute: int = 10
    max_orders_per_day: int = 100
    
    # 黑白名单
    symbol_whitelist: List[str] = Field(default_factory=list)
    symbol_blacklist: List[str] = Field(default_factory=list)
    strategy_whitelist: List[str] = Field(default_factory=list)


class TradingConfig(BaseModel):
    """交易配置汇总"""
    env: EnvConfig
    service: ServiceConfig
    market: MarketConfig
    risk: RiskConfig
    kafka_topics: KafkaTopics = Field(default_factory=KafkaTopics)
    
    @classmethod
    def load(cls, config_path: Optional[str] = None) -> "TradingConfig":
        """加载配置"""
        env_config = EnvConfig()
        
        # 根据环境加载不同配置
        if config_path:
            # TODO: 从文件加载配置
            pass
        
        return cls(
            env=env_config,
            service=ServiceConfig(
                name="trading_system",
                env=env_config.env
            ),
            market=MarketConfig(),
            risk=RiskConfig()
        )


# Tiger 配置函数已移至 configs/tiger_config.py

# 全局配置实例
config = TradingConfig.load()
