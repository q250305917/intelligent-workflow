# -*- coding: utf-8 -*-
"""
飞书工作流节点测试用例

此模块测试飞书工作流节点的各项功能，包括：
- FeishuDataSourceNode: 数据源节点测试
- FeishuDataWriteNode: 数据写入节点测试
- FeishuRecordUpdateNode: 记录更新节点测试
- FeishuRecordSearchNode: 记录搜索节点测试
"""

import pytest
from datetime import datetime
from unittest.mock import Mock, AsyncMock

from app.core.workflow.config import NodeConfig, NodeType
from app.core.workflow.state import WorkflowState
from app.core.connectors.feishu.nodes import (
    FeishuDataSourceNode, FeishuDataWriteNode, 
    FeishuRecordUpdateNode, FeishuRecordSearchNode
)
from app.core.connectors.feishu import (
    FeishuConnector, FeishuTable, FeishuField, 
    FeishuRecord, FeishuFieldType
)


class TestFeishuDataSourceNode:
    """飞书数据源节点测试类"""
    
    @pytest.fixture
    def node_config(self):
        """创建数据源节点配置"""
        return NodeConfig(
            id="feishu_data_source",
            name="飞书数据源",
            type=NodeType.TASK,
            parameters={
                'app_token': 'test_app_token',
                'table_id': 'test_table_id',
                'app_id': 'test_app_id',
                'app_secret': 'test_app_secret',
                'page_size': 50,
                'max_records': 100
            }
        )
    
    @pytest.fixture
    def mock_connector(self):
        """创建模拟连接器"""
        connector = Mock(spec=FeishuConnector)
        connector.is_connected.return_value = True
        connector.connect = AsyncMock()
        
        # 模拟表格信息
        table_info = FeishuTable(
            app_token="test_app_token",
            table_id="test_table_id",
            table_name="测试表格",
            fields=[
                FeishuField("fld1", "标题", FeishuFieldType.TEXT),
                FeishuField("fld2", "数量", FeishuFieldType.NUMBER)
            ]
        )
        connector.get_table_info = AsyncMock(return_value=table_info)
        
        # 模拟记录数据
        records = [
            FeishuRecord(
                record_id="rec1",
                fields={"标题": "测试1", "数量": 100},
                created_time=datetime.now()
            ),
            FeishuRecord(
                record_id="rec2", 
                fields={"标题": "测试2", "数量": 200},
                created_time=datetime.now()
            )
        ]
        connector.list_all_records = AsyncMock(return_value=records)
        
        return connector
    
    @pytest.fixture
    def workflow_state(self):
        """创建工作流状态"""
        return WorkflowState(
            workflow_id="test_workflow",
            execution_id="test_execution"
        )
    
    def test_node_initialization(self, node_config):
        """测试节点初始化"""
        node = FeishuDataSourceNode(node_config)
        
        assert node.node_id == "feishu_data_source"
        assert node.name == "飞书数据源"
        assert node.parameters['app_token'] == 'test_app_token'
        assert node.parameters['table_id'] == 'test_table_id'
    
    def test_node_initialization_missing_params(self):
        """测试节点初始化缺少参数"""
        config = NodeConfig(
            id="test",
            name="测试",
            type=NodeType.TASK,
            parameters={'app_token': 'token'}  # 缺少table_id
        )
        
        with pytest.raises(ValueError, match="缺少必需参数: table_id"):
            FeishuDataSourceNode(config)
    
    @pytest.mark.asyncio
    async def test_execute_success(self, node_config, mock_connector, workflow_state):
        """测试节点执行成功"""
        node = FeishuDataSourceNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_data_source',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {}
        }
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证结果
        assert result['status'] == 'success'
        assert 'table_info' in result
        assert 'records' in result
        assert result['total_count'] == 2
        assert len(result['records']) == 2
        
        # 验证记录格式
        record = result['records'][0]
        assert 'record_id' in record
        assert '标题' in record
        assert '数量' in record
        assert 'created_time' in record
        
        # 验证连接器调用
        mock_connector.connect.assert_called_once()
        mock_connector.get_table_info.assert_called_once_with(
            'test_app_token', 'test_table_id'
        )
        mock_connector.list_all_records.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_execute_with_field_filter(self, node_config, mock_connector, workflow_state):
        """测试带字段筛选的执行"""
        # 添加字段筛选参数
        node_config.parameters['field_names'] = ['标题']
        
        node = FeishuDataSourceNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_data_source',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow', 
            'execution_id': 'test_execution',
            'node_results': {}
        }
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证调用参数
        call_args = mock_connector.list_all_records.call_args
        query_options = call_args.kwargs['options']
        assert query_options.field_names == ['标题']
    
    @pytest.mark.asyncio
    async def test_execute_connector_not_connected(self, node_config, workflow_state):
        """测试连接器未连接的情况"""
        mock_connector = Mock(spec=FeishuConnector)
        mock_connector.is_connected.return_value = False
        mock_connector.connect = AsyncMock()
        mock_connector.get_table_info = AsyncMock()
        mock_connector.list_all_records = AsyncMock(return_value=[])
        
        node = FeishuDataSourceNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_data_source',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {}
        }
        
        # 执行节点
        await node._execute_impl(context, workflow_state)
        
        # 验证连接器被调用连接
        mock_connector.connect.assert_called_once()


class TestFeishuDataWriteNode:
    """飞书数据写入节点测试类"""
    
    @pytest.fixture
    def node_config(self):
        """创建数据写入节点配置"""
        return NodeConfig(
            id="feishu_data_write",
            name="飞书数据写入",
            type=NodeType.TASK,
            parameters={
                'app_token': 'test_app_token',
                'table_id': 'test_table_id',
                'app_id': 'test_app_id',
                'app_secret': 'test_app_secret',
                'data_source': 'records_to_write',
                'batch_size': 50
            }
        )
    
    @pytest.fixture
    def mock_connector(self):
        """创建模拟连接器"""
        connector = Mock(spec=FeishuConnector)
        connector.is_connected.return_value = True
        connector.connect = AsyncMock()
        
        # 模拟批量创建记录
        created_records = [
            FeishuRecord(
                record_id="new_rec1",
                fields={"标题": "新记录1", "数量": 100},
                created_time=datetime.now()
            ),
            FeishuRecord(
                record_id="new_rec2",
                fields={"标题": "新记录2", "数量": 200}, 
                created_time=datetime.now()
            )
        ]
        connector.batch_create_records = AsyncMock(return_value=created_records)
        
        return connector
    
    @pytest.mark.asyncio
    async def test_execute_success(self, node_config, mock_connector):
        """测试写入节点执行成功"""
        node = FeishuDataWriteNode(node_config, connector=mock_connector)
        
        # 准备要写入的数据
        records_to_write = [
            {"标题": "新记录1", "数量": 100},
            {"标题": "新记录2", "数量": 200}
        ]
        
        context = {
            'node_id': 'feishu_data_write',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {},
            'records_to_write': records_to_write
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证结果
        assert result['status'] == 'success'
        assert result['created_count'] == 2
        assert result['input_count'] == 2
        assert len(result['created_records']) == 2
        
        # 验证创建的记录格式
        created_record = result['created_records'][0]
        assert 'record_id' in created_record
        assert '标题' in created_record
        assert '数量' in created_record
        
        # 验证连接器调用
        mock_connector.batch_create_records.assert_called_once_with(
            app_token='test_app_token',
            table_id='test_table_id',
            records_data=records_to_write,
            convert_data=True,
            batch_size=50
        )
    
    @pytest.mark.asyncio
    async def test_execute_single_record(self, node_config, mock_connector):
        """测试写入单条记录"""
        node = FeishuDataWriteNode(node_config, connector=mock_connector)
        
        # 单条记录数据
        single_record = {"标题": "单条记录", "数量": 500}
        
        context = {
            'node_id': 'feishu_data_write',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution', 
            'node_results': {},
            'records_to_write': single_record  # 不是列表
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证结果
        assert result['status'] == 'success'
        assert result['input_count'] == 1
        
        # 验证传递给连接器的数据被转换为列表
        call_args = mock_connector.batch_create_records.call_args
        assert isinstance(call_args.kwargs['records_data'], list)
        assert len(call_args.kwargs['records_data']) == 1
    
    @pytest.mark.asyncio
    async def test_execute_no_data(self, node_config, mock_connector):
        """测试没有数据的情况"""
        from app.core.workflow.nodes import NodeExecutionError
        
        node = FeishuDataWriteNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_data_write',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {}
            # 缺少 records_to_write
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点应该失败
        with pytest.raises(NodeExecutionError, match="写入飞书数据失败"):
            await node._execute_impl(context, workflow_state)


class TestFeishuRecordUpdateNode:
    """飞书记录更新节点测试类"""
    
    @pytest.fixture
    def node_config(self):
        """创建记录更新节点配置"""
        return NodeConfig(
            id="feishu_record_update",
            name="飞书记录更新",
            type=NodeType.TASK,
            parameters={
                'app_token': 'test_app_token',
                'table_id': 'test_table_id',
                'record_id': 'rec_to_update',
                'app_id': 'test_app_id',
                'app_secret': 'test_app_secret',
                'update_fields': {
                    '数量': 999
                },
                'context_fields': {
                    '标题': 'new_title'
                }
            }
        )
    
    @pytest.fixture
    def mock_connector(self):
        """创建模拟连接器"""
        connector = Mock(spec=FeishuConnector)
        connector.is_connected.return_value = True
        connector.connect = AsyncMock()
        
        # 模拟更新记录
        updated_record = FeishuRecord(
            record_id="rec_to_update",
            fields={"标题": "更新后标题", "数量": 999},
            last_modified_time=datetime.now()
        )
        connector.update_record = AsyncMock(return_value=updated_record)
        
        return connector
    
    @pytest.mark.asyncio
    async def test_execute_success(self, node_config, mock_connector):
        """测试更新节点执行成功"""
        node = FeishuRecordUpdateNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_record_update',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {},
            'new_title': '从上下文获取的新标题'  # 用于context_fields
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证结果
        assert result['status'] == 'success'
        assert 'updated_record' in result
        assert 'update_fields' in result
        
        updated_record = result['updated_record']
        assert updated_record['record_id'] == 'rec_to_update'
        assert '标题' in updated_record
        assert '数量' in updated_record
        
        # 验证更新字段包含静态字段和上下文字段
        update_fields = result['update_fields']
        assert update_fields['数量'] == 999
        assert update_fields['标题'] == '从上下文获取的新标题'
        
        # 验证连接器调用
        mock_connector.update_record.assert_called_once_with(
            app_token='test_app_token',
            table_id='test_table_id', 
            record_id='rec_to_update',
            fields=update_fields,
            convert_data=True
        )


class TestFeishuRecordSearchNode:
    """飞书记录搜索节点测试类"""
    
    @pytest.fixture
    def node_config(self):
        """创建记录搜索节点配置"""
        return NodeConfig(
            id="feishu_record_search",
            name="飞书记录搜索",
            type=NodeType.TASK,
            parameters={
                'app_token': 'test_app_token',
                'table_id': 'test_table_id',
                'search_field': '标题',
                'search_value': '${search_keyword}',  # 从上下文获取
                'match_type': 'contains',
                'app_id': 'test_app_id',
                'app_secret': 'test_app_secret'
            }
        )
    
    @pytest.fixture
    def mock_connector(self):
        """创建模拟连接器"""
        connector = Mock(spec=FeishuConnector)
        connector.is_connected.return_value = True
        connector.connect = AsyncMock()
        
        # 模拟搜索结果
        search_results = [
            FeishuRecord(
                record_id="found_rec1",
                fields={"标题": "包含关键词的记录1", "数量": 100},
                created_time=datetime.now()
            ),
            FeishuRecord(
                record_id="found_rec2",
                fields={"标题": "另一个包含关键词的记录", "数量": 200},
                created_time=datetime.now()
            )
        ]
        connector.search_records = AsyncMock(return_value=search_results)
        
        return connector
    
    @pytest.mark.asyncio
    async def test_execute_success(self, node_config, mock_connector):
        """测试搜索节点执行成功"""
        node = FeishuRecordSearchNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_record_search',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {},
            'search_keyword': '关键词'  # 用于替换${search_keyword}
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证结果
        assert result['status'] == 'success'
        assert result['match_count'] == 2
        assert len(result['matching_records']) == 2
        
        # 验证搜索条件
        search_criteria = result['search_criteria']
        assert search_criteria['field'] == '标题'
        assert search_criteria['value'] == '关键词'
        assert search_criteria['match_type'] == 'contains'
        
        # 验证搜索结果格式
        record = result['matching_records'][0]
        assert 'record_id' in record
        assert '标题' in record
        assert '数量' in record
        
        # 验证连接器调用
        mock_connector.search_records.assert_called_once_with(
            app_token='test_app_token',
            table_id='test_table_id',
            search_field='标题',
            search_value='关键词',
            match_type='contains',
            convert_data=True
        )
    
    @pytest.mark.asyncio
    async def test_execute_literal_search_value(self, node_config, mock_connector):
        """测试使用字面值搜索（不是上下文变量）"""
        # 修改为直接的搜索值
        node_config.parameters['search_value'] = '直接搜索值'
        
        node = FeishuRecordSearchNode(node_config, connector=mock_connector)
        
        context = {
            'node_id': 'feishu_record_search',
            'parameters': node_config.parameters,
            'global_data': {},
            'workflow_id': 'test_workflow',
            'execution_id': 'test_execution',
            'node_results': {}
        }
        
        workflow_state = WorkflowState("test_workflow", "test_execution")
        
        # 执行节点
        result = await node._execute_impl(context, workflow_state)
        
        # 验证搜索值
        assert result['search_criteria']['value'] == '直接搜索值'
        
        # 验证连接器调用
        call_args = mock_connector.search_records.call_args
        assert call_args.kwargs['search_value'] == '直接搜索值'


if __name__ == "__main__":
    # 运行测试
    pytest.main([__file__, "-v"])