#!/usr/bin/env python3
"""
统一的ClickHouse客户端
提供一致的接口，支持不同的连接方式
"""

import asyncio
from typing import Dict, List, Optional, Any, Union
from pathlib import Path
import structlog
from clickhouse_connect import get_client as ClickHouseConnectClient

logger = structlog.get_logger()


class ClickHouseClient:
    """
    统一的ClickHouse客户端
    
    支持两种底层驱动：
    1. clickhouse-connect (推荐，功能更全面)
    2. clickhouse-driver (备用，兼容性好)
    """
    
    def __init__(self, 
                 host: str = "localhost",
                 port: int = 8124,
                 database: str = "default",
                 username: str = "default",
                 password: str = "",
                 driver: str = "connect",
                 **kwargs):
        """
        初始化ClickHouse客户端
        
        Args:
            host: ClickHouse服务器地址
            port: ClickHouse端口
            database: 数据库名
            username: 用户名
            password: 密码
            driver: 使用的驱动 ("connect" 或 "driver")
            **kwargs: 其他连接参数
        """
        self.host = host
        self.port = port
        self.database = database
        self.username = username
        self.password = password
        self.driver = driver
        self.kwargs = kwargs
        
        # 客户端实例
        self._client = None
        self._connected = False
        
        logger.info("ClickHouse客户端初始化", 
                   host=host, 
                   port=port, 
                   database=database)
    
    def connect(self):
        """建立连接"""
        try:
            # 使用 clickhouse-connect
            self._client = ClickHouseConnectClient(
                host=self.host,
                port=self.port,
                database=self.database,
                username=self.username,
                password=self.password,
                **self.kwargs
            )
            
            # 测试连接
            self._test_connection()
            self._connected = True
            
            logger.info("ClickHouse连接成功")
            
        except Exception as e:
            logger.error("ClickHouse连接失败", error=str(e))
            raise
    
    def disconnect(self):
        """断开连接"""
        try:
            if self._client and self._connected:
                self._client.close()
                self._connected = False
                logger.info("ClickHouse连接已断开")
                
        except Exception as e:
            logger.error("断开ClickHouse连接失败", error=str(e))
    
    def _test_connection(self):
        """测试连接"""
        result = self._client.query("SELECT 1")
        if not result:
            raise Exception("连接测试失败")
    
    def execute(self, query: str, params: Optional[Dict] = None) -> List:
        """
        执行查询并返回结果
        
        Args:
            query: SQL查询语句
            params: 查询参数
            
        Returns:
            查询结果列表
        """
        if not self._connected:
            self.connect()
        
        try:
            if params:
                result = self._client.query(query, parameters=params)
                return result.result_rows
            else:
                result = self._client.query(query)
                return result.result_rows
                    
        except Exception as e:
            logger.error("执行查询失败", query=query, error=str(e))
            raise
    
    def insert(self, table: str, data: List[Dict], **kwargs) -> bool:
        """
        插入数据
        
        Args:
            table: 表名
            data: 数据列表
            **kwargs: 其他参数
            
        Returns:
            是否成功
        """
        if not self._connected:
            self.connect()
        
        try:
            self._client.insert(table, data, **kwargs)
            logger.debug("数据插入成功", table=table, rows=len(data))
            return True
            
        except Exception as e:
            logger.error("插入数据失败", table=table, error=str(e))
            raise
    
    def query_df(self, query: str, params: Optional[Dict] = None):
        """
        执行查询并返回DataFrame
        
        Args:
            query: SQL查询语句
            params: 查询参数
            
        Returns:
            pandas.DataFrame
        """
        if not self._connected:
            self.connect()
        
        try:
            if params:
                result = self._client.query_df(query, parameters=params)
            else:
                result = self._client.query_df(query)
            
            return result
            
        except Exception as e:
            logger.error("DataFrame查询失败", query=query, error=str(e))
            raise
    
    def get_table_info(self, table: str) -> Dict:
        """
        获取表信息
        
        Args:
            table: 表名
            
        Returns:
            表信息字典
        """
        query = f"DESCRIBE TABLE {table}"
        result = self.execute(query)
        
        columns = []
        for row in result:
            columns.append({
                'name': row[0],
                'type': row[1],
                'default': row[2] if len(row) > 2 else None,
                'comment': row[3] if len(row) > 3 else None
            })
        
        return {
            'table': table,
            'columns': columns
        }
    
    def health_check(self) -> Dict[str, Any]:
        """
        健康检查
        
        Returns:
            健康状态信息
        """
        try:
            if not self._connected:
                self.connect()
            
            # 执行简单查询
            result = self.execute("SELECT version(), now()")
            
            return {
                'status': 'healthy',
                'connected': self._connected,
                'version': result[0][0] if result else 'unknown',
                'server_time': result[0][1] if result and len(result[0]) > 1 else 'unknown'
            }
            
        except Exception as e:
            return {
                'status': 'unhealthy',
                'connected': False,
                'error': str(e)
            }
    
    def __enter__(self):
        """上下文管理器入口"""
        self.connect()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.disconnect()
    
    def __del__(self):
        """析构函数"""
        try:
            self.disconnect()
        except:
            pass


# 便捷函数
def create_client(host: str = "localhost",
                 port: int = 8124,
                 database: str = "default",
                 username: str = "default",
                 password: str = "",
                 driver: str = "connect") -> ClickHouseClient:
    """
    创建ClickHouse客户端的便捷函数
    
    Args:
        host: ClickHouse服务器地址
        port: ClickHouse端口
        database: 数据库名
        username: 用户名
        password: 密码
        driver: 使用的驱动 ("connect" 或 "driver")
        
    Returns:
        ClickHouseClient实例
    """
    return ClickHouseClient(
        host=host,
        port=port,
        database=database,
        username=username,
        password=password,
        driver=driver
    )


# 异步版本（如果需要）
class AsyncClickHouseClient:
    """
    异步ClickHouse客户端
    在线程池中执行同步操作
    """
    
    def __init__(self, client: ClickHouseClient):
        self.client = client
        self.executor = None
    
    async def __aenter__(self):
        """异步上下文管理器入口"""
        loop = asyncio.get_event_loop()
        self.executor = loop.run_in_executor(None, self.client.connect)
        await self.executor
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """异步上下文管理器出口"""
        if self.executor:
            loop = asyncio.get_event_loop()
            await loop.run_in_executor(None, self.client.disconnect)
    
    async def execute(self, query: str, params: Optional[Dict] = None) -> List:
        """异步执行查询"""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self.client.execute, query, params)
    
    async def insert(self, table: str, data: List[Dict], **kwargs) -> bool:
        """异步插入数据"""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self.client.insert, table, data, **kwargs)
    
    async def health_check(self) -> Dict[str, Any]:
        """异步健康检查"""
        loop = asyncio.get_event_loop()
        return await loop.run_in_executor(None, self.client.health_check)
