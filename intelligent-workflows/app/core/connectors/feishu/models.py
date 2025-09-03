# -*- coding: utf-8 -*-
"""
飞书连接器数据模型模块

此模块定义了飞书连接器相关的数据模型，包括：
- FeishuApp: 飞书应用信息
- FeishuTable: 多维表格信息
- FeishuField: 表格字段信息
- FeishuRecord: 表格记录信息
- 数据类型转换和验证
"""

import json
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional, Union


class FeishuFieldType(Enum):
    """飞书多维表格字段类型枚举"""
    TEXT = "text"                   # 文本
    NUMBER = "number"               # 数字
    SINGLE_SELECT = "single_select" # 单选
    MULTI_SELECT = "multi_select"   # 多选
    DATE = "date"                   # 日期
    DATETIME = "datetime"           # 日期时间
    CHECKBOX = "checkbox"           # 复选框
    PERSON = "person"               # 人员
    PHONE = "phone"                 # 电话号码
    EMAIL = "email"                 # 邮箱
    URL = "url"                     # 网址
    ATTACHMENT = "attachment"       # 附件
    LOOKUP = "lookup"               # 关联其他表
    FORMULA = "formula"             # 公式
    CREATED_TIME = "created_time"   # 创建时间
    MODIFIED_TIME = "modified_time" # 最后更新时间
    CREATED_USER = "created_user"   # 创建人
    MODIFIED_USER = "modified_user" # 修改人
    AUTO_NUMBER = "auto_number"     # 自动编号


@dataclass
class FeishuApp:
    """飞书应用信息"""
    app_id: str                     # 应用ID
    app_secret: str                 # 应用密钥
    access_token: Optional[str] = None          # 访问令牌
    tenant_access_token: Optional[str] = None   # 租户访问令牌
    token_expire_time: Optional[datetime] = None    # 令牌过期时间
    
    def is_token_valid(self) -> bool:
        """检查令牌是否有效"""
        if not self.access_token or not self.token_expire_time:
            return False
        return datetime.now() < self.token_expire_time
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        return {
            'app_id': self.app_id,
            'app_secret': '***',  # 隐藏敏感信息
            'access_token': '***' if self.access_token else None,
            'tenant_access_token': '***' if self.tenant_access_token else None,
            'token_expire_time': self.token_expire_time.isoformat() if self.token_expire_time else None
        }


@dataclass
class FeishuField:
    """飞书多维表格字段信息"""
    field_id: str                   # 字段ID
    field_name: str                 # 字段名称
    field_type: FeishuFieldType     # 字段类型
    description: Optional[str] = None           # 字段描述
    is_primary: bool = False                    # 是否为主键字段
    property: Dict[str, Any] = field(default_factory=dict)  # 字段属性
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'FeishuField':
        """从字典创建字段实例"""
        field_type = FeishuFieldType(data.get('type', 'text'))
        return cls(
            field_id=data.get('field_id', ''),
            field_name=data.get('field_name', ''),
            field_type=field_type,
            description=data.get('description'),
            is_primary=data.get('is_primary', False),
            property=data.get('property', {})
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        return {
            'field_id': self.field_id,
            'field_name': self.field_name,
            'field_type': self.field_type.value,
            'description': self.description,
            'is_primary': self.is_primary,
            'property': self.property
        }


@dataclass
class FeishuRecord:
    """飞书多维表格记录信息"""
    record_id: Optional[str] = None             # 记录ID
    fields: Dict[str, Any] = field(default_factory=dict)   # 字段数据
    created_time: Optional[datetime] = None     # 创建时间
    last_modified_time: Optional[datetime] = None   # 最后修改时间
    created_by: Optional[Dict[str, Any]] = None     # 创建者信息
    last_modified_by: Optional[Dict[str, Any]] = None   # 最后修改者信息
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'FeishuRecord':
        """从字典创建记录实例"""
        created_time = None
        if data.get('created_time'):
            created_time = datetime.fromtimestamp(data['created_time'] / 1000)
        
        last_modified_time = None
        if data.get('last_modified_time'):
            last_modified_time = datetime.fromtimestamp(data['last_modified_time'] / 1000)
        
        return cls(
            record_id=data.get('record_id'),
            fields=data.get('fields', {}),
            created_time=created_time,
            last_modified_time=last_modified_time,
            created_by=data.get('created_by'),
            last_modified_by=data.get('last_modified_by')
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        result = {
            'record_id': self.record_id,
            'fields': self.fields
        }
        
        if self.created_time:
            result['created_time'] = int(self.created_time.timestamp() * 1000)
        if self.last_modified_time:
            result['last_modified_time'] = int(self.last_modified_time.timestamp() * 1000)
        if self.created_by:
            result['created_by'] = self.created_by
        if self.last_modified_by:
            result['last_modified_by'] = self.last_modified_by
        
        return result
    
    def get_field_value(self, field_name_or_id: str) -> Any:
        """获取字段值
        
        Args:
            field_name_or_id: 字段名称或字段ID
            
        Returns:
            Any: 字段值
        """
        return self.fields.get(field_name_or_id)
    
    def set_field_value(self, field_name_or_id: str, value: Any) -> None:
        """设置字段值
        
        Args:
            field_name_or_id: 字段名称或字段ID
            value: 字段值
        """
        self.fields[field_name_or_id] = value


@dataclass  
class FeishuTable:
    """飞书多维表格信息"""
    app_token: str                  # 多维表格token
    table_id: str                   # 数据表ID
    table_name: Optional[str] = None            # 数据表名称
    description: Optional[str] = None           # 数据表描述
    fields: List[FeishuField] = field(default_factory=list)     # 字段列表
    record_count: int = 0                       # 记录总数
    
    @classmethod
    def from_dict(cls, app_token: str, data: Dict[str, Any]) -> 'FeishuTable':
        """从字典创建表格实例"""
        fields = []
        if 'fields' in data:
            fields = [FeishuField.from_dict(field_data) for field_data in data['fields']]
        
        return cls(
            app_token=app_token,
            table_id=data.get('table_id', ''),
            table_name=data.get('name'),
            description=data.get('description'),
            fields=fields,
            record_count=data.get('record_count', 0)
        )
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        return {
            'app_token': self.app_token,
            'table_id': self.table_id,
            'table_name': self.table_name,
            'description': self.description,
            'fields': [field.to_dict() for field in self.fields],
            'record_count': self.record_count
        }
    
    def get_field_by_name(self, field_name: str) -> Optional[FeishuField]:
        """根据字段名称获取字段
        
        Args:
            field_name: 字段名称
            
        Returns:
            Optional[FeishuField]: 字段信息，如果不存在返回None
        """
        for field in self.fields:
            if field.field_name == field_name:
                return field
        return None
    
    def get_field_by_id(self, field_id: str) -> Optional[FeishuField]:
        """根据字段ID获取字段
        
        Args:
            field_id: 字段ID
            
        Returns:
            Optional[FeishuField]: 字段信息，如果不存在返回None
        """
        for field in self.fields:
            if field.field_id == field_id:
                return field
        return None
    
    def get_primary_field(self) -> Optional[FeishuField]:
        """获取主键字段
        
        Returns:
            Optional[FeishuField]: 主键字段，如果不存在返回None
        """
        for field in self.fields:
            if field.is_primary:
                return field
        return None


@dataclass
class FeishuQueryOptions:
    """飞书查询选项"""
    page_size: int = 100                        # 每页记录数
    page_token: Optional[str] = None            # 分页token
    view_id: Optional[str] = None               # 视图ID
    field_names: Optional[List[str]] = None     # 指定返回字段名称列表
    filter: Optional[str] = None                # 筛选条件
    sort: Optional[List[Dict[str, Any]]] = None # 排序条件
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        result = {
            'page_size': self.page_size
        }
        
        if self.page_token:
            result['page_token'] = self.page_token
        if self.view_id:
            result['view_id'] = self.view_id
        if self.field_names:
            result['field_names'] = self.field_names
        if self.filter:
            result['filter'] = self.filter
        if self.sort:
            result['sort'] = self.sort
        
        return result


class FeishuDataConverter:
    """飞书数据类型转换器
    
    用于在Python数据类型和飞书数据类型之间进行转换
    """
    
    @staticmethod
    def convert_to_feishu_value(value: Any, field_type: FeishuFieldType) -> Any:
        """将Python值转换为飞书字段值
        
        Args:
            value: Python值
            field_type: 飞书字段类型
            
        Returns:
            Any: 飞书字段值
        """
        if value is None:
            return None
        
        if field_type == FeishuFieldType.TEXT:
            return str(value)
        elif field_type == FeishuFieldType.NUMBER:
            return float(value) if isinstance(value, (int, float)) else None
        elif field_type == FeishuFieldType.CHECKBOX:
            return bool(value)
        elif field_type == FeishuFieldType.DATE:
            if isinstance(value, datetime):
                return int(value.timestamp() * 1000)
            elif isinstance(value, str):
                try:
                    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
                    return int(dt.timestamp() * 1000)
                except ValueError:
                    return None
        elif field_type == FeishuFieldType.DATETIME:
            if isinstance(value, datetime):
                return int(value.timestamp() * 1000)
            elif isinstance(value, str):
                try:
                    dt = datetime.fromisoformat(value.replace('Z', '+00:00'))
                    return int(dt.timestamp() * 1000)
                except ValueError:
                    return None
        elif field_type in [FeishuFieldType.SINGLE_SELECT, FeishuFieldType.MULTI_SELECT]:
            return value  # 选项值直接返回
        elif field_type in [FeishuFieldType.PHONE, FeishuFieldType.EMAIL, FeishuFieldType.URL]:
            return str(value)
        
        return value
    
    @staticmethod
    def convert_from_feishu_value(value: Any, field_type: FeishuFieldType) -> Any:
        """将飞书字段值转换为Python值
        
        Args:
            value: 飞书字段值
            field_type: 飞书字段类型
            
        Returns:
            Any: Python值
        """
        if value is None:
            return None
        
        if field_type == FeishuFieldType.TEXT:
            return str(value) if value else None
        elif field_type == FeishuFieldType.NUMBER:
            return float(value) if value is not None else None
        elif field_type == FeishuFieldType.CHECKBOX:
            return bool(value)
        elif field_type in [FeishuFieldType.DATE, FeishuFieldType.DATETIME]:
            if isinstance(value, (int, float)):
                return datetime.fromtimestamp(value / 1000)
            return value
        elif field_type in [
            FeishuFieldType.CREATED_TIME, 
            FeishuFieldType.MODIFIED_TIME
        ]:
            if isinstance(value, (int, float)):
                return datetime.fromtimestamp(value / 1000)
            return value
        elif field_type in [FeishuFieldType.SINGLE_SELECT, FeishuFieldType.MULTI_SELECT]:
            return value  # 选项值直接返回
        elif field_type in [FeishuFieldType.PHONE, FeishuFieldType.EMAIL, FeishuFieldType.URL]:
            return str(value) if value else None
        
        return value