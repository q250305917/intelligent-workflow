# -*- coding: utf-8 -*-
"""
飞书连接器工作流节点模块

此模块提供飞书连接器的工作流节点实现，包括：
- FeishuDataSourceNode: 飞书数据源节点
- FeishuDataWriteNode: 飞书数据写入节点
- FeishuRecordCreateNode: 飞书记录创建节点
- FeishuRecordUpdateNode: 飞书记录更新节点
- FeishuRecordDeleteNode: 飞书记录删除节点
"""

import logging
from typing import Any, Dict, List, Optional
from datetime import datetime

from ..workflow.nodes import BaseNode, NodeExecutionError
from ..workflow.config import NodeConfig
from ..workflow.state import WorkflowState
from .connector import FeishuConnector
from .models import FeishuQueryOptions
from ..connectors.base import ConnectorConfig

logger = logging.getLogger(__name__)


class FeishuDataSourceNode(BaseNode):
    """飞书数据源节点
    
    从飞书多维表格读取数据，支持：
    - 读取指定表格的所有数据
    - 分页读取大量数据
    - 字段筛选和数据过滤
    - 数据类型自动转换
    """
    
    def __init__(self, config: NodeConfig, connector: Optional[FeishuConnector] = None):
        """初始化飞书数据源节点
        
        Args:
            config: 节点配置
            connector: 飞书连接器实例，如果未提供则根据配置创建
        """
        super().__init__(config)
        self.connector = connector
        
        # 验证必需参数
        required_params = ['app_token', 'table_id']
        for param in required_params:
            if param not in self.parameters:
                raise ValueError(f"飞书数据源节点缺少必需参数: {param}")
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行飞书数据读取"""
        try:
            # 获取或创建连接器
            if not self.connector:
                self.connector = await self._create_connector(context)
            
            # 确保连接器已连接
            if not self.connector.is_connected():
                await self.connector.connect()
            
            # 提取参数
            app_token = self.parameters['app_token']
            table_id = self.parameters['table_id']
            
            # 查询选项配置
            page_size = self.parameters.get('page_size', 100)
            field_names = self.parameters.get('field_names')  # 指定返回的字段
            filter_condition = self.parameters.get('filter')  # 筛选条件
            max_records = self.parameters.get('max_records')  # 最大记录数限制
            
            query_options = FeishuQueryOptions(
                page_size=min(page_size, 500),  # 飞书API限制每页最多500条
                field_names=field_names,
                filter=filter_condition
            )
            
            logger.info(f"开始读取飞书表格数据: {app_token}/{table_id}")
            
            # 获取表格信息
            table_info = await self.connector.get_table_info(app_token, table_id)
            
            # 读取所有记录
            records = await self.connector.list_all_records(
                app_token=app_token,
                table_id=table_id,
                options=query_options,
                convert_data=True,
                max_records=max_records
            )
            
            # 转换记录为字典格式
            records_data = []
            for record in records:
                record_dict = {
                    'record_id': record.record_id,
                    'created_time': record.created_time.isoformat() if record.created_time else None,
                    'last_modified_time': record.last_modified_time.isoformat() if record.last_modified_time else None,
                    **record.fields
                }
                records_data.append(record_dict)
            
            logger.info(f"成功读取 {len(records_data)} 条记录")
            
            return {
                'status': 'success',
                'table_info': {
                    'app_token': table_info.app_token,
                    'table_id': table_info.table_id,
                    'table_name': table_info.table_name,
                    'field_count': len(table_info.fields),
                    'record_count': len(records_data)
                },
                'records': records_data,
                'total_count': len(records_data),
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"飞书数据源节点执行失败: {e}")
            raise NodeExecutionError(f"读取飞书数据失败: {e}") from e
    
    async def _create_connector(self, context: Dict[str, Any]) -> FeishuConnector:
        """根据配置创建飞书连接器"""
        # 从参数或上下文获取认证信息
        app_id = self.parameters.get('app_id') or context.get('feishu_app_id')
        app_secret = self.parameters.get('app_secret') or context.get('feishu_app_secret')
        
        if not app_id or not app_secret:
            raise ValueError("缺少飞书认证信息 (app_id, app_secret)")
        
        # 创建连接器配置
        connector_config = ConnectorConfig(
            name=f"feishu_connector_{self.node_id}",
            connector_type="feishu",
            auth_config={
                'app_id': app_id,
                'app_secret': app_secret
            },
            api_config=self.parameters.get('api_config', {}),
            retry_config=self.parameters.get('retry_config', {}),
            rate_limit_config=self.parameters.get('rate_limit_config', {})
        )
        
        return FeishuConnector(connector_config)


class FeishuDataWriteNode(BaseNode):
    """飞书数据写入节点
    
    将数据写入飞书多维表格，支持：
    - 批量创建记录
    - 数据类型自动转换
    - 写入失败处理
    """
    
    def __init__(self, config: NodeConfig, connector: Optional[FeishuConnector] = None):
        """初始化飞书数据写入节点
        
        Args:
            config: 节点配置
            connector: 飞书连接器实例
        """
        super().__init__(config)
        self.connector = connector
        
        # 验证必需参数
        required_params = ['app_token', 'table_id']
        for param in required_params:
            if param not in self.parameters:
                raise ValueError(f"飞书数据写入节点缺少必需参数: {param}")
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行飞书数据写入"""
        try:
            # 获取或创建连接器
            if not self.connector:
                self.connector = await self._create_connector(context)
            
            # 确保连接器已连接
            if not self.connector.is_connected():
                await self.connector.connect()
            
            # 提取参数
            app_token = self.parameters['app_token']
            table_id = self.parameters['table_id']
            
            # 获取要写入的数据
            data_source = self.parameters.get('data_source', 'input_data')
            records_data = context.get(data_source)
            
            if not records_data:
                raise ValueError(f"未找到要写入的数据: {data_source}")
            
            if not isinstance(records_data, list):
                records_data = [records_data]
            
            logger.info(f"开始写入飞书表格数据: {app_token}/{table_id}, 记录数: {len(records_data)}")
            
            # 批量创建记录
            batch_size = self.parameters.get('batch_size', 100)
            created_records = await self.connector.batch_create_records(
                app_token=app_token,
                table_id=table_id,
                records_data=records_data,
                convert_data=True,
                batch_size=batch_size
            )
            
            # 转换创建的记录为输出格式
            created_records_data = []
            for record in created_records:
                record_dict = {
                    'record_id': record.record_id,
                    'created_time': record.created_time.isoformat() if record.created_time else None,
                    **record.fields
                }
                created_records_data.append(record_dict)
            
            logger.info(f"成功写入 {len(created_records_data)} 条记录")
            
            return {
                'status': 'success',
                'created_records': created_records_data,
                'created_count': len(created_records_data),
                'input_count': len(records_data),
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"飞书数据写入节点执行失败: {e}")
            raise NodeExecutionError(f"写入飞书数据失败: {e}") from e
    
    async def _create_connector(self, context: Dict[str, Any]) -> FeishuConnector:
        """根据配置创建飞书连接器"""
        # 从参数或上下文获取认证信息
        app_id = self.parameters.get('app_id') or context.get('feishu_app_id')
        app_secret = self.parameters.get('app_secret') or context.get('feishu_app_secret')
        
        if not app_id or not app_secret:
            raise ValueError("缺少飞书认证信息 (app_id, app_secret)")
        
        # 创建连接器配置
        connector_config = ConnectorConfig(
            name=f"feishu_connector_{self.node_id}",
            connector_type="feishu",
            auth_config={
                'app_id': app_id,
                'app_secret': app_secret
            },
            api_config=self.parameters.get('api_config', {}),
            retry_config=self.parameters.get('retry_config', {}),
            rate_limit_config=self.parameters.get('rate_limit_config', {})
        )
        
        return FeishuConnector(connector_config)


class FeishuRecordUpdateNode(BaseNode):
    """飞书记录更新节点
    
    更新飞书多维表格中的指定记录
    """
    
    def __init__(self, config: NodeConfig, connector: Optional[FeishuConnector] = None):
        """初始化飞书记录更新节点"""
        super().__init__(config)
        self.connector = connector
        
        # 验证必需参数
        required_params = ['app_token', 'table_id', 'record_id']
        for param in required_params:
            if param not in self.parameters:
                raise ValueError(f"飞书记录更新节点缺少必需参数: {param}")
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行记录更新"""
        try:
            # 获取或创建连接器
            if not self.connector:
                self.connector = await self._create_connector(context)
            
            # 确保连接器已连接
            if not self.connector.is_connected():
                await self.connector.connect()
            
            # 提取参数
            app_token = self.parameters['app_token']
            table_id = self.parameters['table_id']
            record_id = self.parameters['record_id']
            
            # 获取要更新的字段数据
            update_fields = self.parameters.get('update_fields', {})
            
            # 从上下文获取动态字段更新
            context_fields = self.parameters.get('context_fields', {})
            for field_name, context_key in context_fields.items():
                if context_key in context:
                    update_fields[field_name] = context[context_key]
            
            if not update_fields:
                raise ValueError("没有指定要更新的字段")
            
            logger.info(f"更新飞书记录: {app_token}/{table_id}/{record_id}")
            
            # 更新记录
            updated_record = await self.connector.update_record(
                app_token=app_token,
                table_id=table_id,
                record_id=record_id,
                fields=update_fields,
                convert_data=True
            )
            
            return {
                'status': 'success',
                'updated_record': {
                    'record_id': updated_record.record_id,
                    'last_modified_time': updated_record.last_modified_time.isoformat() if updated_record.last_modified_time else None,
                    **updated_record.fields
                },
                'update_fields': update_fields,
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"飞书记录更新节点执行失败: {e}")
            raise NodeExecutionError(f"更新飞书记录失败: {e}") from e
    
    async def _create_connector(self, context: Dict[str, Any]) -> FeishuConnector:
        """根据配置创建飞书连接器"""
        # 从参数或上下文获取认证信息
        app_id = self.parameters.get('app_id') or context.get('feishu_app_id')
        app_secret = self.parameters.get('app_secret') or context.get('feishu_app_secret')
        
        if not app_id or not app_secret:
            raise ValueError("缺少飞书认证信息 (app_id, app_secret)")
        
        # 创建连接器配置
        connector_config = ConnectorConfig(
            name=f"feishu_connector_{self.node_id}",
            connector_type="feishu",
            auth_config={
                'app_id': app_id,
                'app_secret': app_secret
            }
        )
        
        return FeishuConnector(connector_config)


class FeishuRecordSearchNode(BaseNode):
    """飞书记录搜索节点
    
    在飞书多维表格中搜索符合条件的记录
    """
    
    def __init__(self, config: NodeConfig, connector: Optional[FeishuConnector] = None):
        """初始化飞书记录搜索节点"""
        super().__init__(config)
        self.connector = connector
        
        # 验证必需参数
        required_params = ['app_token', 'table_id', 'search_field', 'search_value']
        for param in required_params:
            if param not in self.parameters:
                raise ValueError(f"飞书记录搜索节点缺少必需参数: {param}")
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行记录搜索"""
        try:
            # 获取或创建连接器
            if not self.connector:
                self.connector = await self._create_connector(context)
            
            # 确保连接器已连接
            if not self.connector.is_connected():
                await self.connector.connect()
            
            # 提取参数
            app_token = self.parameters['app_token']
            table_id = self.parameters['table_id']
            search_field = self.parameters['search_field']
            search_value = self.parameters['search_value']
            match_type = self.parameters.get('match_type', 'exact')
            
            # 支持从上下文获取搜索值
            if isinstance(search_value, str) and search_value.startswith('${') and search_value.endswith('}'):
                context_key = search_value[2:-1]
                search_value = context.get(context_key, search_value)
            
            logger.info(f"搜索飞书记录: {app_token}/{table_id}, 字段: {search_field}, 值: {search_value}")
            
            # 搜索记录
            matching_records = await self.connector.search_records(
                app_token=app_token,
                table_id=table_id,
                search_field=search_field,
                search_value=search_value,
                match_type=match_type,
                convert_data=True
            )
            
            # 转换记录为输出格式
            records_data = []
            for record in matching_records:
                record_dict = {
                    'record_id': record.record_id,
                    'created_time': record.created_time.isoformat() if record.created_time else None,
                    'last_modified_time': record.last_modified_time.isoformat() if record.last_modified_time else None,
                    **record.fields
                }
                records_data.append(record_dict)
            
            logger.info(f"搜索到 {len(records_data)} 条匹配记录")
            
            return {
                'status': 'success',
                'search_criteria': {
                    'field': search_field,
                    'value': search_value,
                    'match_type': match_type
                },
                'matching_records': records_data,
                'match_count': len(records_data),
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"飞书记录搜索节点执行失败: {e}")
            raise NodeExecutionError(f"搜索飞书记录失败: {e}") from e
    
    async def _create_connector(self, context: Dict[str, Any]) -> FeishuConnector:
        """根据配置创建飞书连接器"""
        # 从参数或上下文获取认证信息
        app_id = self.parameters.get('app_id') or context.get('feishu_app_id')
        app_secret = self.parameters.get('app_secret') or context.get('feishu_app_secret')
        
        if not app_id or not app_secret:
            raise ValueError("缺少飞书认证信息 (app_id, app_secret)")
        
        # 创建连接器配置
        connector_config = ConnectorConfig(
            name=f"feishu_connector_{self.node_id}",
            connector_type="feishu",
            auth_config={
                'app_id': app_id,
                'app_secret': app_secret
            }
        )
        
        return FeishuConnector(connector_config)