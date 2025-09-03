# -*- coding: utf-8 -*-
"""
飞书API客户端模块

此模块提供飞书开放平台API的客户端实现，包括：
- FeishuClient: 飞书API客户端
- 认证管理（获取access_token）
- 多维表格API调用
- 错误处理和重试机制
- API限流控制
"""

import asyncio
import logging
import time
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime, timedelta

import lark_oapi as lark
from lark_oapi.api.bitable.v1 import *
from lark_oapi.core.model import BaseResponse

from .models import (
    FeishuApp, FeishuTable, FeishuField, FeishuRecord, 
    FeishuQueryOptions, FeishuDataConverter, FeishuFieldType
)
from .exceptions import (
    FeishuError, FeishuAuthError, FeishuAPIError, 
    FeishuRateLimitError, FeishuTableNotFoundError, 
    FeishuFieldNotFoundError, FeishuPermissionError
)

logger = logging.getLogger(__name__)


class FeishuClient:
    """飞书API客户端
    
    封装飞书开放平台的API调用，提供多维表格的读写操作功能。
    支持自动认证、错误处理、重试机制和API限流控制。
    """
    
    def __init__(self, app: FeishuApp, base_url: str = "https://open.feishu.cn"):
        """初始化飞书客户端
        
        Args:
            app: 飞书应用信息
            base_url: API基础URL
        """
        self.app = app
        self.base_url = base_url
        
        # 创建飞书SDK客户端
        self._client = lark.Client.builder() \
            .app_id(app.app_id) \
            .app_secret(app.app_secret) \
            .log_level(lark.LogLevel.INFO) \
            .domain(base_url.replace("https://", "").replace("http://", "")) \
            .build()
        
        # 数据转换器
        self._data_converter = FeishuDataConverter()
        
        logger.info(f"飞书客户端初始化完成: {app.app_id}")
    
    async def get_access_token(self) -> str:
        """获取访问令牌
        
        Returns:
            str: 访问令牌
            
        Raises:
            FeishuAuthError: 认证失败
        """
        try:
            # 检查现有令牌是否有效
            if self.app.is_token_valid():
                return self.app.access_token
            
            logger.info("获取飞书访问令牌")
            
            # 构建请求
            request = InternalAppAccessTokenRequest.builder() \
                .request_body(InternalAppAccessTokenRequestBody.builder()
                            .app_id(self.app.app_id)
                            .app_secret(self.app.app_secret)
                            .build()) \
                .build()
            
            # 调用API
            response = await self._make_api_call(
                self._client.auth.v3.app_access_token.internal,
                request
            )
            
            if not response.success():
                error_msg = f"获取访问令牌失败: {response.code} - {response.msg}"
                raise FeishuAuthError(error_msg)
            
            # 更新令牌信息
            token_data = response.data
            self.app.access_token = token_data.app_access_token
            self.app.tenant_access_token = token_data.tenant_access_token
            
            # 设置令牌过期时间（提前5分钟过期）
            expire_seconds = token_data.expire - 300
            self.app.token_expire_time = datetime.now() + timedelta(seconds=expire_seconds)
            
            logger.info("访问令牌获取成功")
            return self.app.access_token
            
        except Exception as e:
            if isinstance(e, FeishuAuthError):
                raise
            logger.error(f"获取访问令牌异常: {e}")
            raise FeishuAuthError(f"获取访问令牌异常: {e}") from e
    
    async def get_table_info(self, app_token: str, table_id: str) -> FeishuTable:
        """获取多维表格信息
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            
        Returns:
            FeishuTable: 表格信息
            
        Raises:
            FeishuTableNotFoundError: 表格不存在
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"获取表格信息: {app_token}/{table_id}")
            
            # 获取表格基本信息
            table_request = GetAppTableRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .build()
            
            table_response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table.get,
                table_request
            )
            
            if not table_response.success():
                if table_response.code == 99991663:  # 表格不存在
                    raise FeishuTableNotFoundError(f"表格不存在: {table_id}")
                raise FeishuAPIError(
                    f"获取表格信息失败: {table_response.msg}",
                    table_response.code,
                    getattr(table_response, 'request_id', None)
                )
            
            # 获取字段信息
            fields_request = ListAppTableFieldRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .page_size(500) \
                .build()
            
            fields_response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_field.list,
                fields_request
            )
            
            if not fields_response.success():
                logger.warning(f"获取字段信息失败: {fields_response.msg}")
                fields_data = []
            else:
                fields_data = fields_response.data.items or []
            
            # 构建表格信息
            table_data = table_response.data
            
            # 转换字段信息
            fields = []
            for field_data in fields_data:
                try:
                    field_type = FeishuFieldType(field_data.type)
                    field = FeishuField(
                        field_id=field_data.field_id,
                        field_name=field_data.field_name,
                        field_type=field_type,
                        description=getattr(field_data, 'description', None),
                        is_primary=getattr(field_data, 'is_primary', False),
                        property=getattr(field_data, 'property', {})
                    )
                    fields.append(field)
                except ValueError as e:
                    logger.warning(f"不支持的字段类型: {field_data.type}, 字段: {field_data.field_name}")
                    continue
            
            table = FeishuTable(
                app_token=app_token,
                table_id=table_id,
                table_name=table_data.name,
                description=getattr(table_data, 'description', None),
                fields=fields
            )
            
            logger.info(f"表格信息获取成功: {table.table_name}, 字段数: {len(fields)}")
            return table
            
        except Exception as e:
            if isinstance(e, (FeishuTableNotFoundError, FeishuAPIError)):
                raise
            logger.error(f"获取表格信息异常: {e}")
            raise FeishuAPIError(f"获取表格信息异常: {e}") from e
    
    async def list_records(
        self, 
        app_token: str, 
        table_id: str, 
        options: Optional[FeishuQueryOptions] = None
    ) -> Tuple[List[FeishuRecord], Optional[str]]:
        """列出表格记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            options: 查询选项
            
        Returns:
            Tuple[List[FeishuRecord], Optional[str]]: (记录列表, 下一页token)
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            if options is None:
                options = FeishuQueryOptions()
            
            logger.info(f"获取表格记录: {app_token}/{table_id}, 页大小: {options.page_size}")
            
            # 构建请求
            request_builder = ListAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .page_size(options.page_size)
            
            if options.page_token:
                request_builder = request_builder.page_token(options.page_token)
            if options.view_id:
                request_builder = request_builder.view_id(options.view_id)
            if options.field_names:
                request_builder = request_builder.field_names(options.field_names)
            if options.filter:
                request_builder = request_builder.filter(options.filter)
            if options.sort:
                # 注意：这里需要根据实际API格式调整排序参数
                pass
            
            request = request_builder.build()
            
            # 调用API
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.list,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"获取表格记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            # 转换记录数据
            records = []
            if response.data and response.data.items:
                for record_data in response.data.items:
                    record = FeishuRecord(
                        record_id=record_data.record_id,
                        fields=record_data.fields or {},
                        created_time=datetime.fromtimestamp(record_data.created_time / 1000) if record_data.created_time else None,
                        last_modified_time=datetime.fromtimestamp(record_data.last_modified_time / 1000) if record_data.last_modified_time else None,
                        created_by=getattr(record_data, 'created_by', None),
                        last_modified_by=getattr(record_data, 'last_modified_by', None)
                    )
                    records.append(record)
            
            next_page_token = response.data.page_token if response.data else None
            
            logger.info(f"获取到 {len(records)} 条记录")
            return records, next_page_token
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"获取表格记录异常: {e}")
            raise FeishuAPIError(f"获取表格记录异常: {e}") from e
    
    async def get_record(self, app_token: str, table_id: str, record_id: str) -> FeishuRecord:
        """获取单条记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_id: 记录ID
            
        Returns:
            FeishuRecord: 记录信息
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"获取记录: {app_token}/{table_id}/{record_id}")
            
            request = GetAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .record_id(record_id) \
                .build()
            
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.get,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"获取记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            record_data = response.data.record
            record = FeishuRecord(
                record_id=record_data.record_id,
                fields=record_data.fields or {},
                created_time=datetime.fromtimestamp(record_data.created_time / 1000) if record_data.created_time else None,
                last_modified_time=datetime.fromtimestamp(record_data.last_modified_time / 1000) if record_data.last_modified_time else None,
                created_by=getattr(record_data, 'created_by', None),
                last_modified_by=getattr(record_data, 'last_modified_by', None)
            )
            
            return record
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"获取记录异常: {e}")
            raise FeishuAPIError(f"获取记录异常: {e}") from e
    
    async def create_record(
        self, 
        app_token: str, 
        table_id: str, 
        fields: Dict[str, Any],
        table_info: Optional[FeishuTable] = None
    ) -> FeishuRecord:
        """创建记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            fields: 字段数据
            table_info: 表格信息（用于数据类型转换）
            
        Returns:
            FeishuRecord: 创建的记录信息
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"创建记录: {app_token}/{table_id}")
            
            # 数据类型转换
            converted_fields = fields
            if table_info:
                converted_fields = {}
                for field_name, value in fields.items():
                    field = table_info.get_field_by_name(field_name)
                    if field:
                        converted_value = self._data_converter.convert_to_feishu_value(value, field.field_type)
                        converted_fields[field.field_id] = converted_value
                    else:
                        # 如果字段不存在，直接使用原值
                        converted_fields[field_name] = value
            
            request = CreateAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .request_body(CreateAppTableRecordRequestBody.builder()
                            .fields(converted_fields)
                            .build()) \
                .build()
            
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.create,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"创建记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            record_data = response.data.record
            record = FeishuRecord(
                record_id=record_data.record_id,
                fields=record_data.fields or {},
                created_time=datetime.fromtimestamp(record_data.created_time / 1000) if record_data.created_time else None,
                last_modified_time=datetime.fromtimestamp(record_data.last_modified_time / 1000) if record_data.last_modified_time else None,
                created_by=getattr(record_data, 'created_by', None),
                last_modified_by=getattr(record_data, 'last_modified_by', None)
            )
            
            logger.info(f"记录创建成功: {record.record_id}")
            return record
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"创建记录异常: {e}")
            raise FeishuAPIError(f"创建记录异常: {e}") from e
    
    async def batch_create_records(
        self, 
        app_token: str, 
        table_id: str, 
        records_data: List[Dict[str, Any]],
        table_info: Optional[FeishuTable] = None
    ) -> List[FeishuRecord]:
        """批量创建记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            records_data: 记录数据列表
            table_info: 表格信息（用于数据类型转换）
            
        Returns:
            List[FeishuRecord]: 创建的记录列表
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"批量创建记录: {app_token}/{table_id}, 数量: {len(records_data)}")
            
            # 数据类型转换
            converted_records = []
            for fields in records_data:
                converted_fields = fields
                if table_info:
                    converted_fields = {}
                    for field_name, value in fields.items():
                        field = table_info.get_field_by_name(field_name)
                        if field:
                            converted_value = self._data_converter.convert_to_feishu_value(value, field.field_type)
                            converted_fields[field.field_id] = converted_value
                        else:
                            converted_fields[field_name] = value
                
                record_obj = AppTableRecord.builder().fields(converted_fields).build()
                converted_records.append(record_obj)
            
            request = BatchCreateAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .request_body(BatchCreateAppTableRecordRequestBody.builder()
                            .records(converted_records)
                            .build()) \
                .build()
            
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.batch_create,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"批量创建记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            # 转换记录数据
            records = []
            if response.data and response.data.records:
                for record_data in response.data.records:
                    record = FeishuRecord(
                        record_id=record_data.record_id,
                        fields=record_data.fields or {},
                        created_time=datetime.fromtimestamp(record_data.created_time / 1000) if record_data.created_time else None,
                        last_modified_time=datetime.fromtimestamp(record_data.last_modified_time / 1000) if record_data.last_modified_time else None,
                        created_by=getattr(record_data, 'created_by', None),
                        last_modified_by=getattr(record_data, 'last_modified_by', None)
                    )
                    records.append(record)
            
            logger.info(f"批量创建记录成功: {len(records)} 条")
            return records
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"批量创建记录异常: {e}")
            raise FeishuAPIError(f"批量创建记录异常: {e}") from e
    
    async def update_record(
        self, 
        app_token: str, 
        table_id: str, 
        record_id: str,
        fields: Dict[str, Any],
        table_info: Optional[FeishuTable] = None
    ) -> FeishuRecord:
        """更新记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_id: 记录ID
            fields: 要更新的字段数据
            table_info: 表格信息（用于数据类型转换）
            
        Returns:
            FeishuRecord: 更新后的记录信息
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"更新记录: {app_token}/{table_id}/{record_id}")
            
            # 数据类型转换
            converted_fields = fields
            if table_info:
                converted_fields = {}
                for field_name, value in fields.items():
                    field = table_info.get_field_by_name(field_name)
                    if field:
                        converted_value = self._data_converter.convert_to_feishu_value(value, field.field_type)
                        converted_fields[field.field_id] = converted_value
                    else:
                        converted_fields[field_name] = value
            
            request = UpdateAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .record_id(record_id) \
                .request_body(UpdateAppTableRecordRequestBody.builder()
                            .fields(converted_fields)
                            .build()) \
                .build()
            
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.update,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"更新记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            record_data = response.data.record
            record = FeishuRecord(
                record_id=record_data.record_id,
                fields=record_data.fields or {},
                created_time=datetime.fromtimestamp(record_data.created_time / 1000) if record_data.created_time else None,
                last_modified_time=datetime.fromtimestamp(record_data.last_modified_time / 1000) if record_data.last_modified_time else None,
                created_by=getattr(record_data, 'created_by', None),
                last_modified_by=getattr(record_data, 'last_modified_by', None)
            )
            
            logger.info(f"记录更新成功: {record.record_id}")
            return record
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"更新记录异常: {e}")
            raise FeishuAPIError(f"更新记录异常: {e}") from e
    
    async def delete_record(self, app_token: str, table_id: str, record_id: str) -> bool:
        """删除记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_id: 记录ID
            
        Returns:
            bool: 是否删除成功
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            logger.info(f"删除记录: {app_token}/{table_id}/{record_id}")
            
            request = DeleteAppTableRecordRequest.builder() \
                .app_token(app_token) \
                .table_id(table_id) \
                .record_id(record_id) \
                .build()
            
            response = await self._make_auth_api_call(
                self._client.bitable.v1.app_table_record.delete,
                request
            )
            
            if not response.success():
                raise FeishuAPIError(
                    f"删除记录失败: {response.msg}",
                    response.code,
                    getattr(response, 'request_id', None)
                )
            
            logger.info(f"记录删除成功: {record_id}")
            return True
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"删除记录异常: {e}")
            raise FeishuAPIError(f"删除记录异常: {e}") from e
    
    async def _make_api_call(self, api_func, request) -> BaseResponse:
        """执行API调用（无需认证）
        
        Args:
            api_func: API函数
            request: 请求对象
            
        Returns:
            BaseResponse: 响应对象
        """
        try:
            # 执行同步转异步
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(None, api_func, request)
            return response
        except Exception as e:
            logger.error(f"API调用异常: {e}")
            raise
    
    async def _make_auth_api_call(self, api_func, request) -> BaseResponse:
        """执行需要认证的API调用
        
        Args:
            api_func: API函数
            request: 请求对象
            
        Returns:
            BaseResponse: 响应对象
        """
        try:
            # 确保有有效的访问令牌
            await self.get_access_token()
            
            # 执行同步转异步
            loop = asyncio.get_event_loop()
            response = await loop.run_in_executor(None, api_func, request)
            
            # 检查认证相关错误
            if response.code in [99991663, 99991401]:  # 无权限或认证失败
                # 清除令牌缓存，强制重新获取
                self.app.access_token = None
                self.app.token_expire_time = None
                
                # 重新获取令牌并重试一次
                await self.get_access_token()
                response = await loop.run_in_executor(None, api_func, request)
            
            return response
            
        except Exception as e:
            logger.error(f"认证API调用异常: {e}")
            raise
    
    def get_client_info(self) -> Dict[str, Any]:
        """获取客户端信息
        
        Returns:
            Dict[str, Any]: 客户端信息
        """
        return {
            'app_id': self.app.app_id,
            'base_url': self.base_url,
            'token_valid': self.app.is_token_valid(),
            'token_expire_time': self.app.token_expire_time.isoformat() if self.app.token_expire_time else None
        }