# -*- coding: utf-8 -*-
"""
飞书连接器测试用例

此模块测试飞书连接器的各项功能，包括：
- 连接器初始化和连接测试
- 表格信息获取
- 记录读取和写入操作
- 数据类型转换
- 错误处理和重试机制
"""

import pytest
import asyncio
from datetime import datetime
from unittest.mock import Mock, AsyncMock, patch

from app.core.connectors.base import ConnectorConfig
from app.core.connectors.feishu import (
    FeishuConnector, FeishuApp, FeishuTable, FeishuField, 
    FeishuRecord, FeishuQueryOptions, FeishuFieldType,
    FeishuError, FeishuAuthError
)


class TestFeishuConnector:
    """飞书连接器测试类"""
    
    @pytest.fixture
    def connector_config(self):
        """创建测试用的连接器配置"""
        return ConnectorConfig(
            name="test_feishu_connector",
            connector_type="feishu",
            auth_config={
                'app_id': 'test_app_id',
                'app_secret': 'test_app_secret'
            },
            api_config={
                'base_url': 'https://open.feishu.cn',
                'cache_ttl': 300
            },
            retry_config={
                'max_retries': 2,
                'retry_delay': 0.1,
                'backoff_factor': 1.5
            },
            rate_limit_config={
                'requests_per_second': 5,
                'requests_per_minute': 100,
                'concurrent_requests': 3
            }
        )
    
    @pytest.fixture
    def mock_feishu_client(self):
        """创建模拟的飞书客户端"""
        client = Mock()
        client.get_access_token = AsyncMock(return_value="mock_access_token")
        client.get_table_info = AsyncMock()
        client.list_records = AsyncMock()
        client.get_record = AsyncMock()
        client.create_record = AsyncMock()
        client.batch_create_records = AsyncMock()
        client.update_record = AsyncMock()
        client.delete_record = AsyncMock()
        return client
    
    @pytest.fixture
    def sample_table_info(self):
        """创建示例表格信息"""
        fields = [
            FeishuField(
                field_id="fld1",
                field_name="标题",
                field_type=FeishuFieldType.TEXT,
                is_primary=True
            ),
            FeishuField(
                field_id="fld2", 
                field_name="数量",
                field_type=FeishuFieldType.NUMBER
            ),
            FeishuField(
                field_id="fld3",
                field_name="创建日期", 
                field_type=FeishuFieldType.DATE
            )
        ]
        
        return FeishuTable(
            app_token="test_app_token",
            table_id="test_table_id",
            table_name="测试表格",
            description="这是一个测试表格",
            fields=fields,
            record_count=10
        )
    
    @pytest.fixture
    def sample_records(self):
        """创建示例记录数据"""
        records = [
            FeishuRecord(
                record_id="rec1",
                fields={
                    "标题": "记录1",
                    "数量": 100,
                    "创建日期": datetime.now()
                },
                created_time=datetime.now()
            ),
            FeishuRecord(
                record_id="rec2",
                fields={
                    "标题": "记录2", 
                    "数量": 200,
                    "创建日期": datetime.now()
                },
                created_time=datetime.now()
            )
        ]
        return records
    
    def test_connector_initialization(self, connector_config):
        """测试连接器初始化"""
        connector = FeishuConnector(connector_config)
        
        # 验证基本属性
        assert connector.name == "test_feishu_connector"
        assert connector.connector_type == "feishu"
        assert connector.app.app_id == "test_app_id"
        assert connector.app.app_secret == "test_app_secret"
        assert not connector.is_connected()
        
        # 验证配置解析
        assert connector.max_retries == 2
        assert connector.retry_delay == 0.1
        assert connector.requests_per_second == 5
        assert connector.concurrent_requests == 3
    
    def test_connector_initialization_missing_config(self):
        """测试连接器初始化缺少配置的情况"""
        # 缺少app_id
        config_no_app_id = ConnectorConfig(
            name="test",
            connector_type="feishu",
            auth_config={'app_secret': 'secret'}
        )
        
        with pytest.raises(ValueError, match="缺少 app_id"):
            FeishuConnector(config_no_app_id)
        
        # 缺少app_secret
        config_no_secret = ConnectorConfig(
            name="test",
            connector_type="feishu", 
            auth_config={'app_id': 'app_id'}
        )
        
        with pytest.raises(ValueError, match="缺少 app_secret"):
            FeishuConnector(config_no_secret)
    
    @pytest.mark.asyncio
    async def test_connect_success(self, connector_config, mock_feishu_client):
        """测试成功连接"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 执行连接
        result = await connector.connect()
        
        # 验证结果
        assert result is True
        assert connector.is_connected()
        mock_feishu_client.get_access_token.assert_called_once()
    
    @pytest.mark.asyncio
    async def test_connect_failure(self, connector_config, mock_feishu_client):
        """测试连接失败"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟认证失败
        mock_feishu_client.get_access_token.side_effect = Exception("认证失败")
        
        # 执行连接
        result = await connector.connect()
        
        # 验证结果
        assert result is False
        assert not connector.is_connected()
    
    @pytest.mark.asyncio
    async def test_test_connection(self, connector_config, mock_feishu_client):
        """测试连接测试功能"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 测试成功情况
        result = await connector.test_connection()
        assert result is True
        
        # 测试失败情况
        mock_feishu_client.get_access_token.side_effect = Exception("连接失败")
        result = await connector.test_connection()
        assert result is False
    
    @pytest.mark.asyncio
    async def test_get_table_info_with_cache(
        self, connector_config, mock_feishu_client, sample_table_info
    ):
        """测试获取表格信息（带缓存）"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        mock_feishu_client.get_table_info.return_value = sample_table_info
        
        # 第一次调用
        result1 = await connector.get_table_info("app_token", "table_id")
        
        # 第二次调用（应该使用缓存）
        result2 = await connector.get_table_info("app_token", "table_id")
        
        # 验证结果
        assert result1 == sample_table_info
        assert result2 == sample_table_info
        
        # 验证只调用了一次API
        assert mock_feishu_client.get_table_info.call_count == 1
        
        # 验证缓存信息
        cache_info = connector.get_cache_info()
        assert cache_info['cache_count'] == 1
        assert "app_token/table_id" in cache_info['cached_tables']
    
    @pytest.mark.asyncio
    async def test_list_records(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试列出记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟API返回
        mock_feishu_client.list_records.return_value = (sample_records, "next_page_token")
        
        # 执行操作
        query_options = FeishuQueryOptions(page_size=10)
        records, next_token = await connector.list_records(
            "app_token", "table_id", query_options
        )
        
        # 验证结果
        assert len(records) == 2
        assert next_token == "next_page_token"
        assert records[0].record_id == "rec1"
        assert records[1].record_id == "rec2"
        
        # 验证API调用
        mock_feishu_client.list_records.assert_called_once_with(
            "app_token", "table_id", query_options
        )
    
    @pytest.mark.asyncio
    async def test_list_all_records(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试获取所有记录（自动分页）"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟分页返回
        call_count = 0
        async def mock_list_records(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                return sample_records[:1], "page2_token"
            elif call_count == 2:
                return sample_records[1:], None
            else:
                return [], None
        
        mock_feishu_client.list_records.side_effect = mock_list_records
        
        # 执行操作
        all_records = await connector.list_all_records("app_token", "table_id")
        
        # 验证结果
        assert len(all_records) == 2
        assert all_records[0].record_id == "rec1"
        assert all_records[1].record_id == "rec2"
        
        # 验证调用了两次API（分页）
        assert mock_feishu_client.list_records.call_count == 2
    
    @pytest.mark.asyncio
    async def test_create_record(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试创建记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟API返回
        created_record = sample_records[0]
        mock_feishu_client.create_record.return_value = created_record
        
        # 执行操作
        fields_data = {
            "标题": "新记录",
            "数量": 500,
            "创建日期": datetime.now()
        }
        
        result = await connector.create_record("app_token", "table_id", fields_data)
        
        # 验证结果
        assert result.record_id == "rec1"
        assert result.fields["标题"] == "记录1"  # 使用模拟返回的数据
        
        # 验证API调用
        mock_feishu_client.create_record.assert_called_once_with(
            "app_token", "table_id", fields_data, None
        )
    
    @pytest.mark.asyncio
    async def test_batch_create_records(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试批量创建记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟API返回
        mock_feishu_client.batch_create_records.return_value = sample_records
        
        # 执行操作
        batch_data = [
            {"标题": "记录A", "数量": 100},
            {"标题": "记录B", "数量": 200}
        ]
        
        results = await connector.batch_create_records(
            "app_token", "table_id", batch_data
        )
        
        # 验证结果
        assert len(results) == 2
        assert results[0].record_id == "rec1"
        assert results[1].record_id == "rec2"
        
        # 验证API调用
        mock_feishu_client.batch_create_records.assert_called_once_with(
            "app_token", "table_id", batch_data, None
        )
    
    @pytest.mark.asyncio
    async def test_update_record(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试更新记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟API返回
        updated_record = sample_records[0]
        mock_feishu_client.update_record.return_value = updated_record
        
        # 执行操作
        update_fields = {"数量": 999}
        result = await connector.update_record(
            "app_token", "table_id", "rec1", update_fields
        )
        
        # 验证结果
        assert result.record_id == "rec1"
        
        # 验证API调用
        mock_feishu_client.update_record.assert_called_once_with(
            "app_token", "table_id", "rec1", update_fields, None
        )
    
    @pytest.mark.asyncio
    async def test_delete_record(self, connector_config, mock_feishu_client):
        """测试删除记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟API返回
        mock_feishu_client.delete_record.return_value = True
        
        # 执行操作
        result = await connector.delete_record("app_token", "table_id", "rec1")
        
        # 验证结果
        assert result is True
        
        # 验证API调用
        mock_feishu_client.delete_record.assert_called_once_with(
            "app_token", "table_id", "rec1"
        )
    
    @pytest.mark.asyncio
    async def test_search_records(
        self, connector_config, mock_feishu_client, sample_records
    ):
        """测试搜索记录"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟获取所有记录
        connector.list_all_records = AsyncMock(return_value=sample_records)
        
        # 执行搜索
        results = await connector.search_records(
            "app_token", "table_id", "标题", "记录1", "exact"
        )
        
        # 验证结果
        assert len(results) == 1
        assert results[0].record_id == "rec1"
    
    @pytest.mark.asyncio
    async def test_export_table_data_dict_format(
        self, connector_config, mock_feishu_client, sample_table_info, sample_records
    ):
        """测试导出表格数据（字典格式）"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟方法
        connector.get_table_info = AsyncMock(return_value=sample_table_info)
        connector.list_all_records = AsyncMock(return_value=sample_records)
        
        # 执行导出
        data = await connector.export_table_data(
            "app_token", "table_id", format="dict"
        )
        
        # 验证结果
        assert isinstance(data, list)
        assert len(data) == 2
        assert isinstance(data[0], dict)
        assert "标题" in data[0]
        assert "数量" in data[0]
    
    @pytest.mark.asyncio
    async def test_export_table_data_csv_format(
        self, connector_config, mock_feishu_client, sample_table_info, sample_records
    ):
        """测试导出表格数据（CSV格式）"""
        connector = FeishuConnector(connector_config)
        connector.client = mock_feishu_client
        
        # 模拟方法
        connector.get_table_info = AsyncMock(return_value=sample_table_info)
        connector.list_all_records = AsyncMock(return_value=sample_records)
        
        # 执行导出
        csv_data = await connector.export_table_data(
            "app_token", "table_id", format="csv"
        )
        
        # 验证结果
        assert isinstance(csv_data, str)
        assert "标题,数量,创建日期" in csv_data  # 表头
        assert "记录1" in csv_data
        assert "记录2" in csv_data
    
    def test_cache_management(self, connector_config):
        """测试缓存管理"""
        connector = FeishuConnector(connector_config)
        
        # 手动添加缓存项进行测试
        test_table = FeishuTable("app1", "table1", "测试表")
        connector._table_cache["app1/table1"] = test_table
        connector._cache_timestamp["app1/table1"] = datetime.now()
        
        # 验证缓存信息
        cache_info = connector.get_cache_info()
        assert cache_info['cache_count'] == 1
        assert "app1/table1" in cache_info['cached_tables']
        
        # 清空缓存
        connector.clear_cache()
        
        # 验证缓存已清空
        cache_info = connector.get_cache_info()
        assert cache_info['cache_count'] == 0
        assert cache_info['cached_tables'] == []
    
    def test_get_connector_info(self, connector_config):
        """测试获取连接器信息"""
        connector = FeishuConnector(connector_config)
        
        info = connector.get_connector_info()
        
        # 验证信息内容
        assert info['name'] == 'test_feishu_connector'
        assert info['type'] == 'feishu'
        assert info['app_id'] == 'test_app_id'
        assert 'token_valid' in info
        assert 'cache_info' in info
        assert 'client_info' in info
    
    @pytest.mark.asyncio
    async def test_disconnect(self, connector_config):
        """测试断开连接"""
        connector = FeishuConnector(connector_config)
        
        # 添加一些缓存数据
        connector._table_cache["test"] = Mock()
        connector._cache_timestamp["test"] = datetime.now()
        
        # 执行断开连接
        await connector.disconnect()
        
        # 验证状态
        assert not connector.is_connected()
        assert len(connector._table_cache) == 0
        assert len(connector._cache_timestamp) == 0


if __name__ == "__main__":
    # 运行测试
    pytest.main([__file__, "-v"])