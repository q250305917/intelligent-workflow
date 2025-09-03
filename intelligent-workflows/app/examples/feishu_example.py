# -*- coding: utf-8 -*-
"""
飞书连接器使用示例

此示例展示如何使用飞书连接器进行多维表格操作，包括：
- 连接器初始化和认证
- 获取表格信息
- 读取表格数据
- 创建和更新记录
- 搜索和导出功能
"""

import asyncio
import os
from datetime import datetime
from typing import Dict, Any

from app.core.connectors.base import ConnectorConfig
from app.core.connectors.feishu import (
    FeishuConnector, FeishuQueryOptions
)


async def feishu_connector_example():
    """飞书连接器功能演示"""
    
    # 1. 创建连接器配置
    # 注意：在实际使用中，请将这些信息配置在环境变量中
    connector_config = ConnectorConfig(
        name="demo_feishu_connector",
        connector_type="feishu",
        auth_config={
            'app_id': os.getenv('FEISHU_APP_ID', 'your_app_id_here'),
            'app_secret': os.getenv('FEISHU_APP_SECRET', 'your_app_secret_here')
        },
        api_config={
            'base_url': 'https://open.feishu.cn',
            'cache_ttl': 300  # 缓存5分钟
        },
        retry_config={
            'max_retries': 3,
            'retry_delay': 1.0,
            'backoff_factor': 2.0
        },
        rate_limit_config={
            'requests_per_second': 10,
            'requests_per_minute': 600,
            'concurrent_requests': 5
        }
    )
    
    # 2. 创建连接器实例
    print("🔧 初始化飞书连接器...")
    connector = FeishuConnector(connector_config)
    
    # 3. 连接到飞书
    print("🔗 连接到飞书...")
    try:
        success = await connector.connect()
        if not success:
            print("❌ 连接失败，请检查认证配置")
            return
        print("✅ 连接成功")
    except Exception as e:
        print(f"❌ 连接异常: {e}")
        return
    
    # 4. 测试连接
    print("🧪 测试连接...")
    if await connector.test_connection():
        print("✅ 连接测试通过")
    else:
        print("❌ 连接测试失败")
        return
    
    # 示例表格信息（需要替换为实际的值）
    app_token = "your_app_token_here"  # 多维表格的app_token
    table_id = "your_table_id_here"    # 数据表ID
    
    print(f"\n📊 使用表格: {app_token}/{table_id}")
    
    try:
        # 5. 获取表格信息
        print("\n📋 获取表格信息...")
        table_info = await connector.get_table_info(app_token, table_id)
        print(f"表格名称: {table_info.table_name}")
        print(f"字段数量: {len(table_info.fields)}")
        print("字段列表:")
        for field in table_info.fields:
            print(f"  - {field.field_name} ({field.field_type.value})")
        
        # 6. 读取表格数据
        print("\n📖 读取表格数据...")
        query_options = FeishuQueryOptions(page_size=10)
        records, next_token = await connector.list_records(
            app_token, table_id, query_options
        )
        
        print(f"获取到 {len(records)} 条记录")
        if records:
            print("前几条记录:")
            for i, record in enumerate(records[:3]):
                print(f"  记录 {i+1}:")
                for field_name, value in record.fields.items():
                    print(f"    {field_name}: {value}")
        
        # 7. 搜索记录（如果有合适的搜索字段）
        if table_info.fields:
            search_field = table_info.fields[0].field_name  # 使用第一个字段进行搜索
            print(f"\n🔍 搜索记录（字段: {search_field}）...")
            
            # 这里使用一个简单的搜索值，实际使用时应该根据数据内容调整
            search_results = await connector.search_records(
                app_token, table_id, search_field, "测试", "contains"
            )
            print(f"搜索结果: {len(search_results)} 条匹配记录")
        
        # 8. 创建新记录示例（注意：这会实际创建数据）
        print("\n➕ 创建记录示例...")
        print("注意: 以下是创建记录的示例代码，实际运行时请谨慎使用")
        
        create_example = """
        # 创建新记录的示例代码
        new_record_data = {
            table_info.fields[0].field_name: f"测试记录 {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
        }
        
        # 如果有数字类型字段
        for field in table_info.fields:
            if field.field_type.value == 'number':
                new_record_data[field.field_name] = 100
                break
        
        # 创建记录
        created_record = await connector.create_record(
            app_token, table_id, new_record_data
        )
        print(f"创建的记录ID: {created_record.record_id}")
        """
        print(create_example)
        
        # 9. 导出数据示例
        print("\n📤 导出数据示例...")
        exported_data = await connector.export_table_data(
            app_token, table_id, format="dict", convert_data=True
        )
        print(f"导出 {len(exported_data)} 条记录")
        
        # 10. 缓存信息
        print("\n💾 缓存信息:")
        cache_info = connector.get_cache_info()
        print(f"缓存的表格数: {cache_info['cache_count']}")
        print(f"缓存TTL: {cache_info['cache_ttl']} 秒")
        
        # 11. 连接器信息
        print("\n🔧 连接器信息:")
        connector_info = connector.get_connector_info()
        print(f"连接器名称: {connector_info['name']}")
        print(f"连接器类型: {connector_info['type']}")
        print(f"是否连接: {connector_info['is_connected']}")
        print(f"令牌有效: {connector_info['token_valid']}")
        
    except Exception as e:
        print(f"❌ 操作过程中发生错误: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        # 12. 断开连接
        print("\n🔌 断开连接...")
        await connector.disconnect()
        print("✅ 连接已断开")


async def feishu_workflow_example():
    """飞书工作流节点使用示例"""
    
    from app.core.workflow.config import NodeConfig, NodeType
    from app.core.workflow.state import WorkflowState
    from app.core.connectors.feishu.nodes import (
        FeishuDataSourceNode, FeishuDataWriteNode, 
        FeishuRecordSearchNode
    )
    
    print("\n" + "="*50)
    print("📋 飞书工作流节点使用示例")
    print("="*50)
    
    # 1. 创建数据源节点
    data_source_config = NodeConfig(
        id="feishu_data_source",
        name="飞书数据源",
        type=NodeType.TASK,
        parameters={
            'app_token': 'your_app_token_here',
            'table_id': 'your_table_id_here',
            'page_size': 50,
            'max_records': 100,
            # 认证信息可以从环境变量或上下文获取
        }
    )
    
    data_source_node = FeishuDataSourceNode(data_source_config)
    print(f"✅ 创建数据源节点: {data_source_node.name}")
    
    # 2. 创建数据写入节点
    data_write_config = NodeConfig(
        id="feishu_data_write",
        name="飞书数据写入",
        type=NodeType.TASK,
        parameters={
            'app_token': 'your_app_token_here',
            'table_id': 'your_table_id_here',
            'data_source': 'processed_data',
            'batch_size': 50
        }
    )
    
    data_write_node = FeishuDataWriteNode(data_write_config)
    print(f"✅ 创建数据写入节点: {data_write_node.name}")
    
    # 3. 创建搜索节点
    search_config = NodeConfig(
        id="feishu_search",
        name="飞书记录搜索",
        type=NodeType.TASK,
        parameters={
            'app_token': 'your_app_token_here',
            'table_id': 'your_table_id_here',
            'search_field': '标题',
            'search_value': '${search_keyword}',  # 从上下文获取
            'match_type': 'contains'
        }
    )
    
    search_node = FeishuRecordSearchNode(search_config)
    print(f"✅ 创建搜索节点: {search_node.name}")
    
    print("\n💡 工作流节点使用提示:")
    print("1. 在实际工作流中，节点会按依赖关系顺序执行")
    print("2. 数据源节点的输出可以作为写入节点的输入")
    print("3. 搜索节点可以根据上下文动态搜索数据")
    print("4. 所有节点都支持错误处理和重试机制")
    print("5. 认证信息建议通过环境变量或工作流上下文传递")


async def main():
    """主函数"""
    print("🚀 飞书连接器示例程序")
    print("=" * 50)
    
    # 检查环境变量
    if not os.getenv('FEISHU_APP_ID') or not os.getenv('FEISHU_APP_SECRET'):
        print("⚠️  未检测到飞书认证环境变量")
        print("请设置以下环境变量:")
        print("  export FEISHU_APP_ID='your_app_id'")
        print("  export FEISHU_APP_SECRET='your_app_secret'")
        print("\n或者在代码中直接修改认证配置")
        print("\n继续运行演示（使用占位符配置）...")
    
    try:
        # 运行连接器示例
        await feishu_connector_example()
        
        # 运行工作流节点示例
        await feishu_workflow_example()
        
    except KeyboardInterrupt:
        print("\n🛑 用户中断")
    except Exception as e:
        print(f"\n❌ 示例程序异常: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    # 运行示例
    asyncio.run(main())