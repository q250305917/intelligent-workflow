# -*- coding: utf-8 -*-
"""
飞书连接器模块

此模块提供飞书多维表格的完整连接器实现，包括：
- FeishuConnector: 飞书连接器主类
- FeishuClient: 飞书API客户端
- 数据模型和异常定义
- 支持多维表格的读写操作
- 批量操作和错误处理
"""

from .connector import FeishuConnector
from .client import FeishuClient
from .models import (
    FeishuApp, FeishuTable, FeishuField, FeishuRecord, 
    FeishuQueryOptions, FeishuDataConverter, FeishuFieldType
)
from .exceptions import (
    FeishuError, FeishuAuthError, FeishuAPIError, FeishuRateLimitError,
    FeishuTableNotFoundError, FeishuFieldNotFoundError, 
    FeishuDataError, FeishuPermissionError
)

__all__ = [
    # 主要类
    'FeishuConnector',
    'FeishuClient',
    
    # 数据模型
    'FeishuApp',
    'FeishuTable',
    'FeishuField', 
    'FeishuRecord',
    'FeishuQueryOptions',
    'FeishuDataConverter',
    'FeishuFieldType',
    
    # 异常类
    'FeishuError',
    'FeishuAuthError',
    'FeishuAPIError',
    'FeishuRateLimitError',
    'FeishuTableNotFoundError',
    'FeishuFieldNotFoundError',
    'FeishuDataError',
    'FeishuPermissionError'
]