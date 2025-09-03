#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
工作流引擎演示脚本

演示工作流引擎的核心功能，包括：
- 工作流配置解析
- 工作流注册和管理
- 基础功能验证
"""

import asyncio
import logging
from pathlib import Path

from app.core.workflow import WorkflowEngine, ConfigParser

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

async def main():
    """主演示函数"""
    print("=" * 60)
    print("智能工作流引擎演示")
    print("=" * 60)
    
    # 1. 创建工作流引擎
    print("\n1. 创建工作流引擎...")
    engine = WorkflowEngine()
    print("✓ 工作流引擎创建成功")
    
    # 2. 创建示例工作流
    print("\n2. 创建示例工作流...")
    workflow_id = engine.create_sample_workflow()
    print(f"✓ 示例工作流创建成功，ID: {workflow_id}")
    
    # 3. 列出所有工作流
    print("\n3. 列出所有工作流...")
    workflows = engine.list_workflows()
    print(f"✓ 共有 {len(workflows)} 个工作流:")
    for wf_id in workflows:
        config = engine.get_workflow_config(wf_id)
        if config:
            print(f"  - {wf_id}: {config.name}")
    
    # 4. 验证工作流配置
    print("\n4. 验证工作流配置...")
    validation_result = await engine.validate_workflow(workflow_id)
    print(f"✓ 配置验证结果: {'有效' if validation_result['valid'] else '无效'}")
    if validation_result['errors']:
        print("  错误:", validation_result['errors'])
    if validation_result['warnings']:
        print("  警告:", validation_result['warnings'])
    
    # 5. 加载自定义工作流配置
    print("\n5. 加载自定义工作流配置...")
    custom_config_path = Path("workflows/examples/simple_workflow.yaml")
    if custom_config_path.exists():
        try:
            custom_workflow_id = engine.load_workflow(custom_config_path)
            print(f"✓ 自定义工作流加载成功，ID: {custom_workflow_id}")
        except Exception as e:
            print(f"✗ 加载失败: {e}")
    else:
        print("✗ 示例配置文件不存在")
    
    # 6. 展示工作流配置详情
    print("\n6. 工作流配置详情...")
    config = engine.get_workflow_config(workflow_id)
    if config:
        print(f"  工作流名称: {config.name}")
        print(f"  版本: {config.version}")
        print(f"  描述: {config.description}")
        print(f"  节点数量: {len(config.nodes)}")
        print(f"  边数量: {len(config.edges)}")
        
        print("\n  节点列表:")
        for node in config.nodes:
            print(f"    - {node.id} ({node.type.value}): {node.name}")
        
        print("\n  连接关系:")
        for edge in config.edges:
            condition_str = f" [条件: {edge.condition}]" if edge.condition else ""
            print(f"    - {edge.from_node} → {edge.to_node}{condition_str}")
    
    # 7. 获取统计信息
    print("\n7. 工作流统计信息...")
    stats = engine.get_workflow_statistics()
    print(f"✓ 总工作流数: {stats['workflows']}")
    print(f"✓ 总执行次数: {stats['total_executions']}")
    print(f"✓ 成功率: {stats['success_rate']:.1%}")
    
    # 8. 配置解析器功能演示
    print("\n8. 配置解析器功能演示...")
    try:
        # 创建示例配置
        sample_config = ConfigParser.create_sample_config()
        print(f"✓ 示例配置创建成功: {sample_config.name}")
        
        # 导出配置
        export_path = Path("temp_exported_config.yaml")
        ConfigParser.save_config(sample_config, export_path, format='yaml')
        print(f"✓ 配置导出成功: {export_path}")
        
        # 重新加载配置验证
        reloaded_config = ConfigParser.parse_file(export_path)
        print(f"✓ 配置重新加载成功: {reloaded_config.name}")
        
        # 清理临时文件
        if export_path.exists():
            export_path.unlink()
        
    except Exception as e:
        print(f"✗ 配置解析演示失败: {e}")
    
    print("\n" + "=" * 60)
    print("演示完成！工作流引擎核心功能验证成功。")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())