# -*- coding: utf-8 -*-
"""
飞书连接器主实现模块

此模块提供飞书连接器的主要实现，包括：
- FeishuConnector: 飞书连接器主类
- 多维表格读写操作的高级接口
- 数据批量操作和分页支持
- 错误处理和重试机制集成
- API限流控制
"""

import asyncio
import logging
from typing import Any, Dict, List, Optional, Tuple, Union
from datetime import datetime

from tenacity import (
    retry, stop_after_attempt, wait_exponential,
    retry_if_exception_type, before_sleep_log
)

from ..base import BaseConnector, ConnectorConfig
from .client import FeishuClient
from .models import (
    FeishuApp, FeishuTable, FeishuRecord, FeishuQueryOptions,
    FeishuDataConverter
)
from .exceptions import (
    FeishuError, FeishuAuthError, FeishuAPIError, FeishuRateLimitError,
    FeishuTableNotFoundError, FeishuDataError
)

logger = logging.getLogger(__name__)


class FeishuConnector(BaseConnector):
    """飞书连接器
    
    提供飞书多维表格的完整操作接口，包括：
    - 表格信息获取
    - 记录读取（支持分页和筛选）
    - 记录创建、更新、删除
    - 批量操作支持
    - 自动重试和错误处理
    """
    
    def __init__(self, config: ConnectorConfig):
        """初始化飞书连接器
        
        Args:
            config: 连接器配置
        """
        super().__init__(config)
        
        # 验证配置
        self._validate_config()
        
        # 创建飞书应用信息
        auth_config = config.auth_config
        self.app = FeishuApp(
            app_id=auth_config['app_id'],
            app_secret=auth_config['app_secret']
        )
        
        # 创建飞书客户端
        base_url = config.api_config.get('base_url', 'https://open.feishu.cn')
        self.client = FeishuClient(self.app, base_url)
        
        # 数据转换器
        self._data_converter = FeishuDataConverter()
        
        # 表格信息缓存
        self._table_cache: Dict[str, FeishuTable] = {}
        self._cache_ttl = config.api_config.get('cache_ttl', 300)  # 缓存5分钟
        self._cache_timestamp: Dict[str, datetime] = {}
        
        logger.info(f"飞书连接器初始化完成: {self.name}")
    
    def _validate_config(self) -> None:
        """验证配置
        
        Raises:
            ValueError: 配置不完整或无效
        """
        auth_config = self.config.auth_config
        if not auth_config.get('app_id'):
            raise ValueError("飞书连接器配置缺少 app_id")
        if not auth_config.get('app_secret'):
            raise ValueError("飞书连接器配置缺少 app_secret")
    
    async def _connect_impl(self) -> None:
        """具体的连接实现"""
        try:
            # 获取访问令牌来测试连接
            await self.client.get_access_token()
            logger.info("飞书连接器连接成功")
        except Exception as e:
            logger.error(f"飞书连接器连接失败: {e}")
            raise FeishuAuthError(f"连接飞书失败: {e}") from e
    
    async def _disconnect_impl(self) -> None:
        """具体的断开连接实现"""
        # 清理缓存和状态
        self._table_cache.clear()
        self._cache_timestamp.clear()
        logger.info("飞书连接器已断开连接")
    
    async def _test_connection_impl(self) -> bool:
        """具体的连接测试实现"""
        try:
            await self.client.get_access_token()
            return True
        except Exception as e:
            logger.error(f"飞书连接测试失败: {e}")
            return False
    
    async def get_table_info(self, app_token: str, table_id: str, use_cache: bool = True) -> FeishuTable:
        """获取表格信息
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            use_cache: 是否使用缓存
            
        Returns:
            FeishuTable: 表格信息
            
        Raises:
            FeishuTableNotFoundError: 表格不存在
            FeishuAPIError: API调用失败
        """
        cache_key = f"{app_token}/{table_id}"
        
        # 检查缓存
        if use_cache and cache_key in self._table_cache:
            cache_time = self._cache_timestamp.get(cache_key)
            if cache_time and (datetime.now() - cache_time).seconds < self._cache_ttl:
                logger.debug(f"使用缓存的表格信息: {cache_key}")
                return self._table_cache[cache_key]
        
        # 使用重试机制获取表格信息
        table = await self.execute_with_retry(
            self.client.get_table_info,
            app_token,
            table_id
        )
        
        # 更新缓存
        if use_cache:
            self._table_cache[cache_key] = table
            self._cache_timestamp[cache_key] = datetime.now()
        
        return table
    
    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=1, max=10),
        retry=retry_if_exception_type(FeishuRateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING)
    )
    async def list_records(
        self,
        app_token: str,
        table_id: str,
        options: Optional[FeishuQueryOptions] = None,
        convert_data: bool = True
    ) -> Tuple[List[FeishuRecord], Optional[str]]:
        """列出表格记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            options: 查询选项
            convert_data: 是否进行数据类型转换
            
        Returns:
            Tuple[List[FeishuRecord], Optional[str]]: (记录列表, 下一页token)
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            records, next_token = await self.execute_with_retry(
                self.client.list_records,
                app_token,
                table_id,
                options
            )
            
            # 数据类型转换
            if convert_data:
                table_info = await self.get_table_info(app_token, table_id)
                records = await self._convert_records_from_feishu(records, table_info)
            
            return records, next_token
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"列出表格记录异常: {e}")
            raise FeishuAPIError(f"列出表格记录异常: {e}") from e
    
    async def list_all_records(
        self,
        app_token: str,
        table_id: str,
        options: Optional[FeishuQueryOptions] = None,
        convert_data: bool = True,
        max_records: Optional[int] = None
    ) -> List[FeishuRecord]:
        """获取所有表格记录（自动分页）
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            options: 查询选项
            convert_data: 是否进行数据类型转换
            max_records: 最大记录数限制
            
        Returns:
            List[FeishuRecord]: 所有记录列表
            
        Raises:
            FeishuAPIError: API调用失败
        """
        all_records = []
        page_token = None
        
        if options is None:
            options = FeishuQueryOptions()
        
        while True:
            # 设置分页token
            current_options = FeishuQueryOptions(
                page_size=options.page_size,
                page_token=page_token,
                view_id=options.view_id,
                field_names=options.field_names,
                filter=options.filter,
                sort=options.sort
            )
            
            # 获取当前页记录
            records, next_token = await self.list_records(
                app_token, table_id, current_options, convert_data
            )
            
            all_records.extend(records)
            
            # 检查是否达到最大记录数限制
            if max_records and len(all_records) >= max_records:
                all_records = all_records[:max_records]
                break
            
            # 检查是否还有下一页
            if not next_token:
                break
            
            page_token = next_token
        
        logger.info(f"获取到所有记录: {len(all_records)} 条")
        return all_records
    
    async def get_record(
        self,
        app_token: str,
        table_id: str,
        record_id: str,
        convert_data: bool = True
    ) -> FeishuRecord:
        """获取单条记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_id: 记录ID
            convert_data: 是否进行数据类型转换
            
        Returns:
            FeishuRecord: 记录信息
            
        Raises:
            FeishuAPIError: API调用失败
        """
        record = await self.execute_with_retry(
            self.client.get_record,
            app_token,
            table_id,
            record_id
        )
        
        # 数据类型转换
        if convert_data:
            table_info = await self.get_table_info(app_token, table_id)
            records = await self._convert_records_from_feishu([record], table_info)
            record = records[0] if records else record
        
        return record
    
    async def create_record(
        self,
        app_token: str,
        table_id: str,
        fields: Dict[str, Any],
        convert_data: bool = True
    ) -> FeishuRecord:
        """创建记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            fields: 字段数据
            convert_data: 是否进行数据类型转换
            
        Returns:
            FeishuRecord: 创建的记录信息
            
        Raises:
            FeishuAPIError: API调用失败
            FeishuDataError: 数据格式错误
        """
        try:
            table_info = None
            if convert_data:
                table_info = await self.get_table_info(app_token, table_id)
            
            record = await self.execute_with_retry(
                self.client.create_record,
                app_token,
                table_id,
                fields,
                table_info
            )
            
            # 数据类型转换
            if convert_data and table_info:
                records = await self._convert_records_from_feishu([record], table_info)
                record = records[0] if records else record
            
            return record
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"创建记录异常: {e}")
            raise FeishuDataError(f"创建记录异常: {e}") from e
    
    async def batch_create_records(
        self,
        app_token: str,
        table_id: str,
        records_data: List[Dict[str, Any]],
        convert_data: bool = True,
        batch_size: int = 100
    ) -> List[FeishuRecord]:
        """批量创建记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            records_data: 记录数据列表
            convert_data: 是否进行数据类型转换
            batch_size: 每批处理的记录数
            
        Returns:
            List[FeishuRecord]: 创建的记录列表
            
        Raises:
            FeishuAPIError: API调用失败
            FeishuDataError: 数据格式错误
        """
        try:
            all_records = []
            table_info = None
            
            if convert_data:
                table_info = await self.get_table_info(app_token, table_id)
            
            # 分批处理
            for i in range(0, len(records_data), batch_size):
                batch_data = records_data[i:i + batch_size]
                logger.info(f"批量创建记录 {i+1}-{min(i+batch_size, len(records_data))}/{len(records_data)}")
                
                records = await self.execute_with_retry(
                    self.client.batch_create_records,
                    app_token,
                    table_id,
                    batch_data,
                    table_info
                )
                
                # 数据类型转换
                if convert_data and table_info:
                    records = await self._convert_records_from_feishu(records, table_info)
                
                all_records.extend(records)
                
                # 批次间短暂延迟，避免触发限流
                if i + batch_size < len(records_data):
                    await asyncio.sleep(0.1)
            
            logger.info(f"批量创建记录完成: {len(all_records)} 条")
            return all_records
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"批量创建记录异常: {e}")
            raise FeishuDataError(f"批量创建记录异常: {e}") from e
    
    async def update_record(
        self,
        app_token: str,
        table_id: str,
        record_id: str,
        fields: Dict[str, Any],
        convert_data: bool = True
    ) -> FeishuRecord:
        """更新记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_id: 记录ID
            fields: 要更新的字段数据
            convert_data: 是否进行数据类型转换
            
        Returns:
            FeishuRecord: 更新后的记录信息
            
        Raises:
            FeishuAPIError: API调用失败
            FeishuDataError: 数据格式错误
        """
        try:
            table_info = None
            if convert_data:
                table_info = await self.get_table_info(app_token, table_id)
            
            record = await self.execute_with_retry(
                self.client.update_record,
                app_token,
                table_id,
                record_id,
                fields,
                table_info
            )
            
            # 数据类型转换
            if convert_data and table_info:
                records = await self._convert_records_from_feishu([record], table_info)
                record = records[0] if records else record
            
            return record
            
        except Exception as e:
            if isinstance(e, FeishuAPIError):
                raise
            logger.error(f"更新记录异常: {e}")
            raise FeishuDataError(f"更新记录异常: {e}") from e
    
    async def delete_record(
        self,
        app_token: str,
        table_id: str,
        record_id: str
    ) -> bool:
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
        return await self.execute_with_retry(
            self.client.delete_record,
            app_token,
            table_id,
            record_id
        )
    
    async def batch_delete_records(
        self,
        app_token: str,
        table_id: str,
        record_ids: List[str],
        batch_size: int = 50
    ) -> Dict[str, bool]:
        """批量删除记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            record_ids: 记录ID列表
            batch_size: 每批处理的记录数
            
        Returns:
            Dict[str, bool]: 每个记录ID的删除结果
            
        Raises:
            FeishuAPIError: API调用失败
        """
        results = {}
        
        # 分批处理删除操作
        for i in range(0, len(record_ids), batch_size):
            batch_ids = record_ids[i:i + batch_size]
            logger.info(f"批量删除记录 {i+1}-{min(i+batch_size, len(record_ids))}/{len(record_ids)}")
            
            # 并发删除单个记录（飞书API不支持批量删除）
            tasks = []
            for record_id in batch_ids:
                task = self.delete_record(app_token, table_id, record_id)
                tasks.append((record_id, task))
            
            # 等待所有删除操作完成
            for record_id, task in tasks:
                try:
                    result = await task
                    results[record_id] = result
                except Exception as e:
                    logger.error(f"删除记录失败: {record_id}, 错误: {e}")
                    results[record_id] = False
            
            # 批次间短暂延迟
            if i + batch_size < len(record_ids):
                await asyncio.sleep(0.1)
        
        success_count = sum(1 for success in results.values() if success)
        logger.info(f"批量删除记录完成: 成功 {success_count}/{len(record_ids)}")
        return results
    
    async def search_records(
        self,
        app_token: str,
        table_id: str,
        search_field: str,
        search_value: Any,
        match_type: str = "exact",  # exact, contains, starts_with, ends_with
        convert_data: bool = True
    ) -> List[FeishuRecord]:
        """搜索记录
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            search_field: 搜索字段名称
            search_value: 搜索值
            match_type: 匹配类型
            convert_data: 是否进行数据类型转换
            
        Returns:
            List[FeishuRecord]: 匹配的记录列表
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            # 获取所有记录（简单实现，生产环境应该使用飞书的筛选功能）
            all_records = await self.list_all_records(
                app_token, table_id, convert_data=convert_data
            )
            
            # 客户端筛选
            matching_records = []
            for record in all_records:
                field_value = record.get_field_value(search_field)
                if field_value is None:
                    continue
                
                field_value_str = str(field_value).lower()
                search_value_str = str(search_value).lower()
                
                match = False
                if match_type == "exact":
                    match = field_value_str == search_value_str
                elif match_type == "contains":
                    match = search_value_str in field_value_str
                elif match_type == "starts_with":
                    match = field_value_str.startswith(search_value_str)
                elif match_type == "ends_with":
                    match = field_value_str.endswith(search_value_str)
                
                if match:
                    matching_records.append(record)
            
            logger.info(f"搜索到 {len(matching_records)} 条匹配记录")
            return matching_records
            
        except Exception as e:
            logger.error(f"搜索记录异常: {e}")
            raise FeishuAPIError(f"搜索记录异常: {e}") from e
    
    async def export_table_data(
        self,
        app_token: str,
        table_id: str,
        format: str = "dict",  # dict, list, csv
        convert_data: bool = True
    ) -> Union[List[Dict[str, Any]], List[List[Any]], str]:
        """导出表格数据
        
        Args:
            app_token: 多维表格token
            table_id: 数据表ID
            format: 导出格式（dict, list, csv）
            convert_data: 是否进行数据类型转换
            
        Returns:
            Union[List[Dict], List[List], str]: 导出的数据
            
        Raises:
            FeishuAPIError: API调用失败
        """
        try:
            # 获取表格信息和所有记录
            table_info = await self.get_table_info(app_token, table_id)
            records = await self.list_all_records(
                app_token, table_id, convert_data=convert_data
            )
            
            if format == "dict":
                # 返回字典列表
                return [record.fields for record in records]
            
            elif format == "list":
                # 返回二维数组
                if not table_info.fields:
                    return []
                
                # 表头
                headers = [field.field_name for field in table_info.fields]
                result = [headers]
                
                # 数据行
                for record in records:
                    row = []
                    for field in table_info.fields:
                        value = record.get_field_value(field.field_name)
                        row.append(value)
                    result.append(row)
                
                return result
            
            elif format == "csv":
                # 返回CSV字符串
                import csv
                import io
                
                if not table_info.fields:
                    return ""
                
                output = io.StringIO()
                writer = csv.writer(output)
                
                # 表头
                headers = [field.field_name for field in table_info.fields]
                writer.writerow(headers)
                
                # 数据行
                for record in records:
                    row = []
                    for field in table_info.fields:
                        value = record.get_field_value(field.field_name)
                        # 处理特殊数据类型
                        if isinstance(value, datetime):
                            value = value.isoformat()
                        elif value is None:
                            value = ""
                        row.append(str(value))
                    writer.writerow(row)
                
                return output.getvalue()
            
            else:
                raise ValueError(f"不支持的导出格式: {format}")
                
        except Exception as e:
            logger.error(f"导出表格数据异常: {e}")
            raise FeishuAPIError(f"导出表格数据异常: {e}") from e
    
    async def _convert_records_from_feishu(
        self, 
        records: List[FeishuRecord], 
        table_info: FeishuTable
    ) -> List[FeishuRecord]:
        """将飞书记录数据转换为Python数据类型
        
        Args:
            records: 飞书记录列表
            table_info: 表格信息
            
        Returns:
            List[FeishuRecord]: 转换后的记录列表
        """
        converted_records = []
        
        for record in records:
            converted_fields = {}
            
            for field in table_info.fields:
                # 尝试通过字段ID获取值
                value = record.fields.get(field.field_id)
                if value is None:
                    # 尝试通过字段名称获取值
                    value = record.fields.get(field.field_name)
                
                if value is not None:
                    # 转换数据类型
                    converted_value = self._data_converter.convert_from_feishu_value(
                        value, field.field_type
                    )
                    converted_fields[field.field_name] = converted_value
            
            # 创建转换后的记录
            converted_record = FeishuRecord(
                record_id=record.record_id,
                fields=converted_fields,
                created_time=record.created_time,
                last_modified_time=record.last_modified_time,
                created_by=record.created_by,
                last_modified_by=record.last_modified_by
            )
            
            converted_records.append(converted_record)
        
        return converted_records
    
    def clear_cache(self) -> None:
        """清空表格信息缓存"""
        self._table_cache.clear()
        self._cache_timestamp.clear()
        logger.info("飞书连接器缓存已清空")
    
    def get_cache_info(self) -> Dict[str, Any]:
        """获取缓存信息
        
        Returns:
            Dict[str, Any]: 缓存信息
        """
        return {
            'cached_tables': list(self._table_cache.keys()),
            'cache_count': len(self._table_cache),
            'cache_ttl': self._cache_ttl
        }
    
    def get_connector_info(self) -> Dict[str, Any]:
        """获取连接器详细信息
        
        Returns:
            Dict[str, Any]: 连接器信息
        """
        base_info = self.get_info()
        base_info.update({
            'app_id': self.app.app_id,
            'token_valid': self.app.is_token_valid(),
            'cache_info': self.get_cache_info(),
            'client_info': self.client.get_client_info()
        })
        return base_info