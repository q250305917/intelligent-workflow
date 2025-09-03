# -*- coding: utf-8 -*-
"""
连接器基础类模块

此模块定义了所有连接器的基础接口和通用功能，包括：
- BaseConnector: 连接器抽象基类
- ConnectorConfig: 连接器配置数据类
- ConnectorError: 连接器异常类
- 重试机制和错误处理
"""

import asyncio
import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union
from datetime import datetime
import traceback

logger = logging.getLogger(__name__)


class ConnectorError(Exception):
    """连接器基础异常类"""
    pass


class ConnectorAuthError(ConnectorError):
    """连接器认证异常"""
    pass


class ConnectorRateLimitError(ConnectorError):
    """连接器限流异常"""
    pass


class ConnectorNetworkError(ConnectorError):
    """连接器网络异常"""
    pass


@dataclass
class ConnectorConfig:
    """连接器配置数据类"""
    name: str                                           # 连接器名称
    connector_type: str                                 # 连接器类型
    auth_config: Dict[str, Any] = field(default_factory=dict)     # 认证配置
    api_config: Dict[str, Any] = field(default_factory=dict)      # API配置
    retry_config: Dict[str, Any] = field(default_factory=dict)    # 重试配置
    rate_limit_config: Dict[str, Any] = field(default_factory=dict)   # 限流配置
    metadata: Dict[str, Any] = field(default_factory=dict)        # 元数据
    
    def __post_init__(self):
        """初始化后处理，设置默认值"""
        # 设置默认重试配置
        retry_defaults = {
            'max_retries': 3,
            'retry_delay': 1.0,
            'backoff_factor': 2.0,
            'retry_on_errors': ['network', 'timeout', 'rate_limit']
        }
        for key, value in retry_defaults.items():
            if key not in self.retry_config:
                self.retry_config[key] = value
        
        # 设置默认限流配置
        rate_limit_defaults = {
            'requests_per_second': 10,
            'requests_per_minute': 600,
            'concurrent_requests': 5
        }
        for key, value in rate_limit_defaults.items():
            if key not in self.rate_limit_config:
                self.rate_limit_config[key] = value


class BaseConnector(ABC):
    """连接器抽象基类
    
    定义了所有连接器的基本接口和通用功能：
    - 连接管理
    - 认证处理
    - 错误处理和重试机制
    - API限流控制
    """
    
    def __init__(self, config: ConnectorConfig):
        """初始化连接器
        
        Args:
            config: 连接器配置
        """
        self.config = config
        self.name = config.name
        self.connector_type = config.connector_type
        
        # 重试配置
        self.max_retries = config.retry_config.get('max_retries', 3)
        self.retry_delay = config.retry_config.get('retry_delay', 1.0)
        self.backoff_factor = config.retry_config.get('backoff_factor', 2.0)
        self.retry_on_errors = config.retry_config.get('retry_on_errors', [])
        
        # 限流配置
        self.requests_per_second = config.rate_limit_config.get('requests_per_second', 10)
        self.requests_per_minute = config.rate_limit_config.get('requests_per_minute', 600)
        self.concurrent_requests = config.rate_limit_config.get('concurrent_requests', 5)
        
        # 限流状态
        self._last_request_time = 0.0
        self._request_count_per_minute = 0
        self._minute_start_time = datetime.now().timestamp()
        self._semaphore = asyncio.Semaphore(self.concurrent_requests)
        
        # 连接状态
        self._is_connected = False
        
        logger.info(f"连接器初始化完成: {self.name} ({self.connector_type})")
    
    async def connect(self) -> bool:
        """连接到外部系统
        
        Returns:
            bool: 连接是否成功
        """
        try:
            await self._connect_impl()
            self._is_connected = True
            logger.info(f"连接器连接成功: {self.name}")
            return True
        except Exception as e:
            logger.error(f"连接器连接失败: {self.name}, 错误: {e}")
            self._is_connected = False
            return False
    
    async def disconnect(self) -> None:
        """断开连接"""
        try:
            await self._disconnect_impl()
            self._is_connected = False
            logger.info(f"连接器断开连接: {self.name}")
        except Exception as e:
            logger.error(f"连接器断开连接失败: {self.name}, 错误: {e}")
    
    def is_connected(self) -> bool:
        """检查连接状态
        
        Returns:
            bool: 是否已连接
        """
        return self._is_connected
    
    async def test_connection(self) -> bool:
        """测试连接
        
        Returns:
            bool: 连接测试是否成功
        """
        try:
            return await self._test_connection_impl()
        except Exception as e:
            logger.error(f"连接测试失败: {self.name}, 错误: {e}")
            return False
    
    async def execute_with_retry(self, operation_func, *args, **kwargs) -> Any:
        """带重试机制执行操作
        
        Args:
            operation_func: 要执行的操作函数
            *args: 位置参数
            **kwargs: 关键字参数
            
        Returns:
            Any: 操作结果
            
        Raises:
            ConnectorError: 重试耗尽后仍然失败
        """
        retry_count = 0
        last_error = None
        
        while retry_count <= self.max_retries:
            try:
                # 执行限流控制
                await self._rate_limit()
                
                # 执行操作
                async with self._semaphore:
                    result = await operation_func(*args, **kwargs)
                
                # 操作成功
                if retry_count > 0:
                    logger.info(f"操作重试成功: {self.name}, 重试次数: {retry_count}")
                
                return result
                
            except Exception as e:
                last_error = e
                retry_count += 1
                
                # 判断是否需要重试
                if not self._should_retry(e, retry_count):
                    break
                
                if retry_count <= self.max_retries:
                    # 计算延迟时间
                    delay = self.retry_delay * (self.backoff_factor ** (retry_count - 1))
                    logger.warning(f"操作失败，准备重试: {self.name}, "
                                 f"重试次数: {retry_count}/{self.max_retries}, "
                                 f"延迟: {delay}秒, 错误: {e}")
                    
                    # 等待后重试
                    await asyncio.sleep(delay)
                else:
                    # 重试耗尽
                    logger.error(f"操作重试耗尽: {self.name}, 错误: {e}")
                    break
        
        # 抛出最后一个错误
        error_info = f"操作失败，重试耗尽 ({retry_count-1}次): {str(last_error)}"
        if logger.isEnabledFor(logging.DEBUG):
            error_info += f"\n{traceback.format_exc()}"
        
        raise ConnectorError(error_info) from last_error
    
    async def _rate_limit(self) -> None:
        """执行API限流控制"""
        current_time = datetime.now().timestamp()
        
        # 检查每分钟限制
        if current_time - self._minute_start_time >= 60:
            self._minute_start_time = current_time
            self._request_count_per_minute = 0
        
        if self._request_count_per_minute >= self.requests_per_minute:
            wait_time = 60 - (current_time - self._minute_start_time)
            logger.warning(f"达到每分钟请求限制，等待: {wait_time:.1f}秒")
            await asyncio.sleep(wait_time)
            self._minute_start_time = datetime.now().timestamp()
            self._request_count_per_minute = 0
        
        # 检查每秒限制
        time_since_last_request = current_time - self._last_request_time
        min_interval = 1.0 / self.requests_per_second
        
        if time_since_last_request < min_interval:
            wait_time = min_interval - time_since_last_request
            await asyncio.sleep(wait_time)
        
        self._last_request_time = datetime.now().timestamp()
        self._request_count_per_minute += 1
    
    def _should_retry(self, error: Exception, retry_count: int) -> bool:
        """判断是否应该重试
        
        Args:
            error: 发生的异常
            retry_count: 当前重试次数
            
        Returns:
            bool: 是否应该重试
        """
        if retry_count > self.max_retries:
            return False
        
        # 根据异常类型判断是否重试
        if isinstance(error, ConnectorAuthError):
            return 'auth' in self.retry_on_errors
        elif isinstance(error, ConnectorRateLimitError):
            return 'rate_limit' in self.retry_on_errors
        elif isinstance(error, ConnectorNetworkError):
            return 'network' in self.retry_on_errors
        elif isinstance(error, asyncio.TimeoutError):
            return 'timeout' in self.retry_on_errors
        
        # 默认情况下，对网络相关错误进行重试
        return 'network' in self.retry_on_errors
    
    @abstractmethod
    async def _connect_impl(self) -> None:
        """具体的连接实现，由子类实现"""
        pass
    
    @abstractmethod
    async def _disconnect_impl(self) -> None:
        """具体的断开连接实现，由子类实现"""
        pass
    
    @abstractmethod
    async def _test_connection_impl(self) -> bool:
        """具体的连接测试实现，由子类实现"""
        pass
    
    def get_info(self) -> Dict[str, Any]:
        """获取连接器信息
        
        Returns:
            Dict[str, Any]: 连接器信息
        """
        return {
            'name': self.name,
            'type': self.connector_type,
            'is_connected': self._is_connected,
            'config': {
                'max_retries': self.max_retries,
                'retry_delay': self.retry_delay,
                'requests_per_second': self.requests_per_second,
                'requests_per_minute': self.requests_per_minute,
                'concurrent_requests': self.concurrent_requests
            },
            'stats': {
                'request_count_per_minute': self._request_count_per_minute,
                'last_request_time': self._last_request_time
            }
        }