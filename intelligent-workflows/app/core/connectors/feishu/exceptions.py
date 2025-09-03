# -*- coding: utf-8 -*-
"""
飞书连接器异常定义模块

此模块定义了飞书连接器相关的异常类，包括：
- FeishuError: 飞书基础异常
- FeishuAuthError: 认证异常
- FeishuRateLimitError: 限流异常
- FeishuAPIError: API调用异常
- FeishuDataError: 数据处理异常
"""

from ..base import ConnectorError, ConnectorAuthError, ConnectorRateLimitError


class FeishuError(ConnectorError):
    """飞书连接器基础异常"""
    pass


class FeishuAuthError(ConnectorAuthError):
    """飞书认证异常
    
    当飞书API认证失败时抛出，包括：
    - App ID或App Secret错误
    - Access Token过期或无效
    - 权限不足
    """
    pass


class FeishuRateLimitError(ConnectorRateLimitError):
    """飞书API限流异常
    
    当达到飞书API调用频率限制时抛出
    """
    pass


class FeishuAPIError(FeishuError):
    """飞书API调用异常
    
    当飞书API返回错误响应时抛出
    """
    
    def __init__(self, message: str, code: str = None, request_id: str = None):
        """初始化API异常
        
        Args:
            message: 错误消息
            code: 错误代码
            request_id: 请求ID
        """
        super().__init__(message)
        self.code = code
        self.request_id = request_id
    
    def __str__(self):
        """返回异常字符串表示"""
        parts = [super().__str__()]
        if self.code:
            parts.append(f"错误代码: {self.code}")
        if self.request_id:
            parts.append(f"请求ID: {self.request_id}")
        return " | ".join(parts)


class FeishuDataError(FeishuError):
    """飞书数据处理异常
    
    当数据格式错误或处理失败时抛出
    """
    pass


class FeishuTableNotFoundError(FeishuError):
    """飞书多维表格不存在异常"""
    pass


class FeishuFieldNotFoundError(FeishuError):
    """飞书多维表格字段不存在异常"""
    pass


class FeishuPermissionError(FeishuAuthError):
    """飞书权限不足异常"""
    pass