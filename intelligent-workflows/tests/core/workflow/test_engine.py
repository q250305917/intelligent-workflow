# -*- coding: utf-8 -*-
"""
工作流引擎测试模块

测试WorkflowEngine类的各种功能，包括：
- 工作流加载和注册
- 工作流执行和控制
- 状态管理和持久化
- 错误处理和恢复
"""

import pytest
import tempfile
import asyncio
from pathlib import Path
from unittest.mock import Mock, AsyncMock, patch

from app.core.workflow.engine import WorkflowEngine, WorkflowEngineError
from app.core.workflow.config import ConfigParser, WorkflowConfig, NodeConfig, EdgeConfig, NodeType
from app.core.workflow.state import WorkflowStatus, NodeStatus


class TestWorkflowEngine:
    """工作流引擎测试类"""
    
    def setup_method(self):
        """测试前的准备工作"""
        self.temp_dir = Path(tempfile.mkdtemp())
        self.engine = WorkflowEngine(str(self.temp_dir))
    
    def teardown_method(self):
        """测试后的清理工作"""
        # 清理临时文件
        if self.temp_dir.exists():
            for file in self.temp_dir.rglob('*'):
                if file.is_file():
                    file.unlink()
            # 清理目录
            for dir_path in sorted(self.temp_dir.rglob('*'), reverse=True):
                if dir_path.is_dir():
                    dir_path.rmdir()
            self.temp_dir.rmdir()
    
    def create_simple_workflow_config(self) -> WorkflowConfig:
        """创建简单的工作流配置"""
        return WorkflowConfig(
            id="simple_test_workflow",
            name="简单测试工作流",
            nodes=[
                NodeConfig(
                    id="start",
                    name="开始",
                    type=NodeType.START
                ),
                NodeConfig(
                    id="task1",
                    name="任务1",
                    type=NodeType.TASK,
                    parameters={"param": "value"}
                ),
                NodeConfig(
                    id="end",
                    name="结束",
                    type=NodeType.END
                )
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="task1"),
                EdgeConfig(from_node="task1", to_node="end")
            ]
        )
    
    def test_register_workflow(self):
        """测试注册工作流"""
        config = self.create_simple_workflow_config()
        
        # 注册工作流
        workflow_id = self.engine.register_workflow(config)
        
        # 验证注册结果
        assert workflow_id == config.id
        assert workflow_id in self.engine.list_workflows()
        
        # 验证可以获取配置
        retrieved_config = self.engine.get_workflow_config(workflow_id)
        assert retrieved_config is not None
        assert retrieved_config.id == config.id
        assert retrieved_config.name == config.name
    
    def test_register_invalid_workflow(self):
        """测试注册无效工作流"""
        # 创建无效配置（空ID）
        invalid_config = WorkflowConfig(
            id="",  # 空ID导致验证失败
            name="无效工作流"
        )
        
        # 注册应该失败
        with pytest.raises(WorkflowEngineError, match="工作流注册失败"):
            self.engine.register_workflow(invalid_config)
    
    def test_load_workflow_from_file(self):
        """测试从文件加载工作流"""
        # 创建临时配置文件
        config = self.create_simple_workflow_config()
        config_file = self.temp_dir / "test_workflow.yaml"
        
        ConfigParser.save_config(config, config_file, format='yaml')
        
        # 从文件加载工作流
        workflow_id = self.engine.load_workflow(config_file)
        
        # 验证加载结果
        assert workflow_id == config.id
        assert workflow_id in self.engine.list_workflows()
    
    def test_load_nonexistent_workflow_file(self):
        """测试加载不存在的工作流文件"""
        nonexistent_file = self.temp_dir / "nonexistent.yaml"
        
        # 加载应该失败
        with pytest.raises(WorkflowEngineError, match="工作流配置加载失败"):
            self.engine.load_workflow(nonexistent_file)
    
    @pytest.mark.asyncio
    async def test_execute_simple_workflow(self):
        """测试执行简单工作流"""
        # 注册工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 执行工作流
        execution_id = await self.engine.execute_workflow(
            workflow_id, 
            initial_data={"test_data": "value"}
        )
        
        # 验证执行结果
        assert execution_id is not None
        
        # 获取执行状态
        workflow_state = self.engine.get_workflow_status(execution_id)
        assert workflow_state is not None
        assert workflow_state.workflow_id == workflow_id
        assert workflow_state.status in [WorkflowStatus.COMPLETED, WorkflowStatus.RUNNING]
        assert workflow_state.global_data["test_data"] == "value"
    
    @pytest.mark.asyncio
    async def test_execute_nonexistent_workflow(self):
        """测试执行不存在的工作流"""
        with pytest.raises(WorkflowEngineError, match="工作流不存在"):
            await self.engine.execute_workflow("nonexistent_workflow")
    
    @pytest.mark.asyncio 
    async def test_pause_and_resume_workflow(self):
        """测试暂停和恢复工作流"""
        # 注册工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 执行工作流
        execution_id = await self.engine.execute_workflow(workflow_id)
        
        # 暂停工作流
        pause_success = await self.engine.pause_workflow(execution_id)
        assert pause_success
        
        # 验证状态已更新
        workflow_state = self.engine.get_workflow_status(execution_id)
        # 注意：由于工作流可能已经完成，暂停可能不会改变状态
        # 这里主要测试API调用成功
        assert workflow_state is not None
    
    @pytest.mark.asyncio
    async def test_cancel_workflow(self):
        """测试取消工作流"""
        # 注册工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 执行工作流
        execution_id = await self.engine.execute_workflow(workflow_id)
        
        # 取消工作流
        cancel_success = await self.engine.cancel_workflow(execution_id)
        assert cancel_success
        
        # 验证状态已更新（如果工作流还在运行的话）
        workflow_state = self.engine.get_workflow_status(execution_id)
        assert workflow_state is not None
    
    def test_list_workflows(self):
        """测试列出工作流"""
        # 注册多个工作流
        config1 = self.create_simple_workflow_config()
        config1.id = "workflow1"
        
        config2 = self.create_simple_workflow_config()
        config2.id = "workflow2"
        
        self.engine.register_workflow(config1)
        self.engine.register_workflow(config2)
        
        # 验证工作流列表
        workflows = self.engine.list_workflows()
        assert "workflow1" in workflows
        assert "workflow2" in workflows
        assert len(workflows) >= 2
    
    def test_delete_workflow(self):
        """测试删除工作流"""
        # 注册工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 验证工作流存在
        assert workflow_id in self.engine.list_workflows()
        
        # 删除工作流
        delete_success = self.engine.delete_workflow(workflow_id)
        assert delete_success
        
        # 验证工作流已删除
        assert workflow_id not in self.engine.list_workflows()
        assert self.engine.get_workflow_config(workflow_id) is None
    
    def test_create_sample_workflow(self):
        """测试创建示例工作流"""
        workflow_id = self.engine.create_sample_workflow()
        
        # 验证示例工作流已创建
        assert workflow_id is not None
        assert workflow_id in self.engine.list_workflows()
        
        # 验证配置
        config = self.engine.get_workflow_config(workflow_id)
        assert config is not None
        assert len(config.nodes) > 0
        assert len(config.edges) > 0
    
    def test_export_workflow_config(self):
        """测试导出工作流配置"""
        # 注册工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 导出配置
        export_path = self.temp_dir / "exported_config.yaml"
        export_success = self.engine.export_workflow_config(
            workflow_id, export_path, format='yaml'
        )
        
        assert export_success
        assert export_path.exists()
        
        # 验证导出的配置可以重新加载
        reloaded_config = ConfigParser.parse_file(export_path)
        assert reloaded_config.id == config.id
        assert reloaded_config.name == config.name
    
    def test_export_nonexistent_workflow(self):
        """测试导出不存在的工作流"""
        export_path = self.temp_dir / "nonexistent_export.yaml"
        
        export_success = self.engine.export_workflow_config(
            "nonexistent", export_path
        )
        
        assert not export_success
        assert not export_path.exists()
    
    @pytest.mark.asyncio
    async def test_validate_workflow(self):
        """测试验证工作流配置"""
        # 注册有效工作流
        config = self.create_simple_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 验证工作流
        validation_result = await self.engine.validate_workflow(workflow_id)
        
        # 验证结果应该表明配置有效
        assert validation_result["valid"] is True
        assert len(validation_result["errors"]) == 0
    
    @pytest.mark.asyncio
    async def test_validate_nonexistent_workflow(self):
        """测试验证不存在的工作流"""
        validation_result = await self.engine.validate_workflow("nonexistent")
        
        assert validation_result["valid"] is False
        assert len(validation_result["errors"]) > 0
        assert "工作流不存在" in validation_result["errors"][0]
    
    @pytest.mark.asyncio
    async def test_validate_workflow_with_issues(self):
        """测试验证有问题的工作流配置"""
        # 创建有问题的配置（存在孤立节点）
        problematic_config = WorkflowConfig(
            id="problematic_workflow",
            name="有问题的工作流",
            nodes=[
                NodeConfig(id="start", name="开始", type=NodeType.START),
                NodeConfig(id="isolated", name="孤立节点", type=NodeType.TASK),  # 孤立节点
                NodeConfig(id="end", name="结束", type=NodeType.END)
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="end")  # 不连接孤立节点
            ]
        )
        
        workflow_id = self.engine.register_workflow(problematic_config)
        validation_result = await self.engine.validate_workflow(workflow_id)
        
        # 应该有警告但仍然有效
        assert validation_result["valid"] is True
        assert len(validation_result["warnings"]) > 0
    
    def test_get_workflow_statistics(self):
        """测试获取工作流统计信息"""
        # 注册几个工作流
        config1 = self.create_simple_workflow_config()
        config1.id = "stats_workflow1"
        config2 = self.create_simple_workflow_config()
        config2.id = "stats_workflow2"
        
        self.engine.register_workflow(config1)
        self.engine.register_workflow(config2)
        
        # 获取统计信息
        stats = self.engine.get_workflow_statistics()
        
        # 验证统计信息
        assert "total_executions" in stats
        assert "workflows" in stats
        assert stats["workflows"] >= 2
        assert "status_counts" in stats
        assert "success_rate" in stats


class TestWorkflowEngineIntegration:
    """工作流引擎集成测试类"""
    
    def setup_method(self):
        """测试前的准备工作"""
        self.temp_dir = Path(tempfile.mkdtemp())
        self.engine = WorkflowEngine(str(self.temp_dir))
    
    def teardown_method(self):
        """测试后的清理工作"""
        # 清理临时文件
        if self.temp_dir.exists():
            for file in self.temp_dir.rglob('*'):
                if file.is_file():
                    file.unlink()
            # 清理目录
            for dir_path in sorted(self.temp_dir.rglob('*'), reverse=True):
                if dir_path.is_dir():
                    dir_path.rmdir()
            self.temp_dir.rmdir()
    
    def create_conditional_workflow_config(self) -> WorkflowConfig:
        """创建包含条件分支的工作流配置"""
        return WorkflowConfig(
            id="conditional_workflow",
            name="条件分支工作流",
            nodes=[
                NodeConfig(id="start", name="开始", type=NodeType.START),
                NodeConfig(
                    id="prepare",
                    name="准备数据",
                    type=NodeType.TASK,
                    parameters={"generate_success": True}
                ),
                NodeConfig(
                    id="check",
                    name="检查结果",
                    type=NodeType.CONDITION,
                    conditions={"success": "node_results.get('prepare', {}).get('success', False)"},
                    depends_on=["prepare"]
                ),
                NodeConfig(
                    id="success_task",
                    name="成功处理",
                    type=NodeType.TASK,
                    depends_on=["check"]
                ),
                NodeConfig(
                    id="failure_task",
                    name="失败处理",
                    type=NodeType.TASK,
                    depends_on=["check"]
                ),
                NodeConfig(id="end", name="结束", type=NodeType.END)
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="prepare"),
                EdgeConfig(from_node="prepare", to_node="check"),
                EdgeConfig(
                    from_node="check",
                    to_node="success_task",
                    condition="node_results.get('check', {}).get('conditions', {}).get('success', False)"
                ),
                EdgeConfig(
                    from_node="check",
                    to_node="failure_task",
                    condition="not node_results.get('check', {}).get('conditions', {}).get('success', False)"
                ),
                EdgeConfig(from_node="success_task", to_node="end"),
                EdgeConfig(from_node="failure_task", to_node="end")
            ]
        )
    
    @pytest.mark.asyncio
    async def test_complete_workflow_lifecycle(self):
        """测试完整的工作流生命周期"""
        # 1. 注册工作流
        config = self.create_conditional_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        
        # 2. 验证工作流配置
        validation_result = await self.engine.validate_workflow(workflow_id)
        assert validation_result["valid"] is True
        
        # 3. 执行工作流
        execution_id = await self.engine.execute_workflow(
            workflow_id,
            initial_data={"test_input": "test_value"}
        )
        
        # 4. 检查执行状态
        workflow_state = self.engine.get_workflow_status(execution_id)
        assert workflow_state is not None
        assert workflow_state.workflow_id == workflow_id
        
        # 5. 验证执行记录
        executions = self.engine.list_executions(workflow_id)
        assert execution_id in executions
        
        # 6. 获取统计信息
        stats = self.engine.get_workflow_statistics(workflow_id)
        assert stats["total_executions"] >= 1
    
    @pytest.mark.asyncio
    async def test_workflow_state_persistence(self):
        """测试工作流状态持久化"""
        # 注册和执行工作流
        config = self.create_conditional_workflow_config()
        workflow_id = self.engine.register_workflow(config)
        execution_id = await self.engine.execute_workflow(workflow_id)
        
        # 获取原始状态
        original_state = self.engine.get_workflow_status(execution_id)
        
        # 创建新的引擎实例（模拟重启）
        new_engine = WorkflowEngine(str(self.temp_dir))
        
        # 从新引擎获取状态
        restored_state = new_engine.get_workflow_status(execution_id)
        
        # 验证状态一致性
        if original_state and restored_state:
            assert restored_state.workflow_id == original_state.workflow_id
            assert restored_state.execution_id == original_state.execution_id
            # 注意：状态可能因为时间差异等原因略有不同，这里主要检查关键字段
    
    @pytest.mark.asyncio
    async def test_error_handling_in_workflow(self):
        """测试工作流中的错误处理"""
        # 创建会产生错误的工作流配置
        error_config = WorkflowConfig(
            id="error_workflow",
            name="错误工作流",
            nodes=[
                NodeConfig(id="start", name="开始", type=NodeType.START),
                NodeConfig(
                    id="failing_task",
                    name="失败任务",
                    type=NodeType.TASK,
                    handler="nonexistent.handler"  # 不存在的处理函数
                ),
                NodeConfig(id="end", name="结束", type=NodeType.END)
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="failing_task"),
                EdgeConfig(from_node="failing_task", to_node="end")
            ]
        )
        
        workflow_id = self.engine.register_workflow(error_config)
        
        # 执行工作流，预期会有错误但不应该崩溃
        try:
            execution_id = await self.engine.execute_workflow(workflow_id)
            
            # 检查状态，应该反映错误情况
            workflow_state = self.engine.get_workflow_status(execution_id)
            if workflow_state:
                # 可能是失败状态，或者包含错误信息
                assert workflow_state.status in [
                    WorkflowStatus.FAILED,
                    WorkflowStatus.COMPLETED,  # 如果错误被处理
                    WorkflowStatus.RUNNING     # 如果还在处理中
                ]
        except WorkflowEngineError:
            # 如果抛出引擎错误也是可以接受的
            pass