# -*- coding: utf-8 -*-
"""
连接器模块

此模块提供各种外部系统的连接器实现，支持：
- 飞书连接器：多维表格读写操作
- 基础连接器抽象类
- 连接器工厂和管理
"""

from .base import BaseConnector, ConnectorConfig, ConnectorError
from .feishu import FeishuConnector

__all__ = [
    'BaseConnector',
    'ConnectorConfig', 
    'ConnectorError',
    'FeishuConnector'
]