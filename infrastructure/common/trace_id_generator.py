"""统一的 Trace ID 生成器"""

import uuid
from datetime import datetime, timezone
from typing import Optional


class TraceIdGenerator:
    """统一的 Trace ID 生成器，生成更有意义的追踪ID"""
    
    @staticmethod
    def generate_meaningful_trace_id(
        symbol: Optional[str] = None,
        strategy: Optional[str] = None,
        direction: Optional[str] = None,
        service: Optional[str] = None
    ) -> str:
        """
        生成有意义的 trace_id
        
        格式：YYYYMMDD-HHMMSS-SYMBOL-STRATEGY-DIRECTION+SEQ
        或者：YYYYMMDD-HHMMSS-SERVICE-RANDOM
        
        Args:
            symbol: 股票代码
            strategy: 策略名称  
            direction: 方向 (L=Long, S=Short, F=Flat)
            service: 服务名称（当没有交易信息时使用）
            
        Returns:
            格式化的 trace_id
        """
        now = datetime.now(timezone.utc)
        timestamp = now.strftime('%Y%m%d-%H%M%S')
        
        # 生成序列号（基于微秒）
        sequence = (now.microsecond % 1000)
        seq_str = f"{sequence:03d}"
        
        if symbol and strategy:
            # 交易相关的 trace_id
            symbol_clean = symbol.replace('-', '').replace('.', '')[:6]  # 限制长度
            strategy_clean = strategy.replace('_', '')[:8]  # 限制长度
            direction_part = direction[:1] if direction else "U"  # U=Unknown
            
            return f"{timestamp}-{symbol_clean}-{strategy_clean}-{direction_part}{seq_str}"
        
        elif service:
            # 服务相关的 trace_id
            service_clean = service.replace('_', '').replace('-', '')[:12]
            random_part = uuid.uuid4().hex[:4]  # 4位随机字符
            
            return f"{timestamp}-{service_clean}-{random_part}"
        
        else:
            # 通用 trace_id（保留一些随机性）
            random_part = uuid.uuid4().hex[:8]  # 8位随机字符
            return f"{timestamp}-GENERAL-{random_part}"
    
    @staticmethod
    def generate_trading_trace_id(
        symbol: str,
        strategy: str,
        target_position: float
    ) -> str:
        """为交易信号生成专用的 trace_id"""
        direction = "L" if target_position > 0 else "S" if target_position < 0 else "F"
        return TraceIdGenerator.generate_meaningful_trace_id(
            symbol=symbol,
            strategy=strategy,
            direction=direction
        )
    
    @staticmethod
    def generate_service_trace_id(service_name: str) -> str:
        """为服务操作生成专用的 trace_id"""
        return TraceIdGenerator.generate_meaningful_trace_id(
            service=service_name
        )
    
    @staticmethod
    def is_meaningful_trace_id(trace_id: str) -> bool:
        """检查是否是有意义的 trace_id 格式"""
        if not trace_id or len(trace_id) < 15:
            return False
        
        # 检查是否以日期时间开头：YYYYMMDD-HHMMSS
        parts = trace_id.split('-')
        if len(parts) < 3:
            return False
        
        try:
            # 验证日期部分
            datetime.strptime(f"{parts[0]}-{parts[1]}", '%Y%m%d-%H%M%S')
            return True
        except ValueError:
            return False
