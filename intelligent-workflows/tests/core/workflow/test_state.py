# -*- coding: utf-8 -*-
"""
工作流状态管理器测试模块

测试StateManager类的各种功能，包括：
- 状态创建和更新
- 状态持久化和加载
- 状态快照和恢复
- 节点状态管理
"""

import pytest
import tempfile
import uuid
from pathlib import Path
from datetime import datetime

from app.core.workflow.state import (
    StateManager, WorkflowState, WorkflowStatus, NodeState, NodeStatus
)


class TestStateManager:
    """状态管理器测试类"""
    
    def setup_method(self):
        """测试前的准备工作"""
        self.temp_dir = Path(tempfile.mkdtemp())
        self.state_manager = StateManager(str(self.temp_dir))
    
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
    
    def test_create_workflow_state(self):
        """测试创建工作流状态"""
        workflow_id = "test_workflow"
        
        # 创建工作流状态
        state = self.state_manager.create_workflow_state(
            workflow_id=workflow_id,
            global_data={"key": "value"}
        )
        
        # 验证状态
        assert state.workflow_id == workflow_id
        assert state.status == WorkflowStatus.PENDING
        assert state.global_data == {"key": "value"}
        assert state.execution_id is not None
        assert len(state.execution_id) > 0
        
        # 验证状态已保存到管理器
        retrieved_state = self.state_manager.get_state(state.execution_id)
        assert retrieved_state is not None
        assert retrieved_state.workflow_id == workflow_id
    
    def test_update_workflow_status(self):
        """测试更新工作流状态"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 更新状态为运行中
        success = self.state_manager.update_workflow_status(
            execution_id, WorkflowStatus.RUNNING, current_node="task1"
        )
        
        assert success
        
        # 验证更新后的状态
        updated_state = self.state_manager.get_state(execution_id)
        assert updated_state.status == WorkflowStatus.RUNNING
        assert updated_state.current_node == "task1"
        assert updated_state.start_time is not None
        
        # 更新状态为完成
        success = self.state_manager.update_workflow_status(
            execution_id, WorkflowStatus.COMPLETED
        )
        
        assert success
        
        # 验证完成状态
        completed_state = self.state_manager.get_state(execution_id)
        assert completed_state.status == WorkflowStatus.COMPLETED
        assert completed_state.end_time is not None
    
    def test_update_workflow_status_not_found(self):
        """测试更新不存在的工作流状态"""
        fake_execution_id = str(uuid.uuid4())
        
        success = self.state_manager.update_workflow_status(
            fake_execution_id, WorkflowStatus.RUNNING
        )
        
        assert not success
    
    def test_update_node_state(self):
        """测试更新节点状态"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 更新节点状态
        success = self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.RUNNING,
            input_data={"input": "data"},
            output_data={"output": "result"}
        )
        
        assert success
        
        # 验证节点状态
        updated_state = self.state_manager.get_state(execution_id)
        assert "task1" in updated_state.nodes
        
        node_state = updated_state.nodes["task1"]
        assert node_state.status == NodeStatus.RUNNING
        assert node_state.input_data == {"input": "data"}
        assert node_state.output_data == {"output": "result"}
        assert node_state.start_time is not None
        
        # 更新节点状态为完成
        success = self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.COMPLETED,
            output_data={"final_output": "final_result"}
        )
        
        assert success
        
        # 验证完成状态
        final_state = self.state_manager.get_state(execution_id)
        final_node_state = final_state.nodes["task1"]
        assert final_node_state.status == NodeStatus.COMPLETED
        assert final_node_state.end_time is not None
        assert "final_output" in final_node_state.output_data
    
    def test_save_and_load_state(self):
        """测试状态保存和加载"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state(
            "test_workflow",
            global_data={"key": "value"}
        )
        execution_id = state.execution_id
        
        # 添加节点状态
        self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.COMPLETED,
            output_data={"result": "success"}
        )
        
        # 保存状态
        save_success = self.state_manager.save_state(execution_id)
        assert save_success
        
        # 验证文件存在
        state_file = self.temp_dir / f"{execution_id}.json"
        assert state_file.exists()
        
        # 创建新的状态管理器（清除内存状态）
        new_state_manager = StateManager(str(self.temp_dir))
        
        # 加载状态
        loaded_state = new_state_manager.load_state(execution_id)
        assert loaded_state is not None
        assert loaded_state.workflow_id == "test_workflow"
        assert loaded_state.global_data == {"key": "value"}
        assert "task1" in loaded_state.nodes
        assert loaded_state.nodes["task1"].status == NodeStatus.COMPLETED
    
    def test_list_executions(self):
        """测试列出执行记录"""
        # 创建多个工作流执行
        state1 = self.state_manager.create_workflow_state("workflow1")
        state2 = self.state_manager.create_workflow_state("workflow2")
        state3 = self.state_manager.create_workflow_state("workflow1")  # 同一工作流的另一次执行
        
        # 保存状态
        self.state_manager.save_state(state1.execution_id)
        self.state_manager.save_state(state2.execution_id)
        self.state_manager.save_state(state3.execution_id)
        
        # 列出所有执行
        all_executions = self.state_manager.list_executions()
        assert len(all_executions) >= 3
        assert state1.execution_id in all_executions
        assert state2.execution_id in all_executions
        assert state3.execution_id in all_executions
        
        # 按工作流ID过滤
        workflow1_executions = self.state_manager.list_executions("workflow1")
        assert len(workflow1_executions) >= 2
        assert state1.execution_id in workflow1_executions
        assert state3.execution_id in workflow1_executions
        assert state2.execution_id not in workflow1_executions
    
    def test_delete_state(self):
        """测试删除状态"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 保存状态
        self.state_manager.save_state(execution_id)
        
        # 验证状态存在
        assert self.state_manager.get_state(execution_id) is not None
        state_file = self.temp_dir / f"{execution_id}.json"
        assert state_file.exists()
        
        # 删除状态
        delete_success = self.state_manager.delete_state(execution_id)
        assert delete_success
        
        # 验证状态已删除
        assert self.state_manager.get_state(execution_id) is None
        assert not state_file.exists()
    
    def test_create_snapshot(self):
        """测试创建状态快照"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 添加一些数据
        self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.COMPLETED
        )
        
        # 创建快照
        snapshot_name = "checkpoint_1"
        success = self.state_manager.create_snapshot(execution_id, snapshot_name)
        assert success
        
        # 验证快照文件存在
        snapshot_file = self.temp_dir / "snapshots" / f"{execution_id}_{snapshot_name}.json"
        assert snapshot_file.exists()
    
    def test_restore_snapshot(self):
        """测试恢复状态快照"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 添加初始数据
        self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.COMPLETED,
            output_data={"result": "initial"}
        )
        
        # 创建快照
        snapshot_name = "before_change"
        self.state_manager.create_snapshot(execution_id, snapshot_name)
        
        # 修改状态
        self.state_manager.update_node_state(
            execution_id, "task1", NodeStatus.FAILED,
            output_data={"result": "changed"},
            error_info="Some error"
        )
        
        # 验证状态已修改
        changed_state = self.state_manager.get_state(execution_id)
        assert changed_state.nodes["task1"].status == NodeStatus.FAILED
        assert changed_state.nodes["task1"].output_data["result"] == "changed"
        
        # 恢复快照
        restore_success = self.state_manager.restore_snapshot(execution_id, snapshot_name)
        assert restore_success
        
        # 验证状态已恢复
        restored_state = self.state_manager.get_state(execution_id)
        assert restored_state.nodes["task1"].status == NodeStatus.COMPLETED
        assert restored_state.nodes["task1"].output_data["result"] == "initial"
        assert restored_state.nodes["task1"].error_info is None
    
    def test_restore_nonexistent_snapshot(self):
        """测试恢复不存在的快照"""
        # 创建工作流状态
        state = self.state_manager.create_workflow_state("test_workflow")
        execution_id = state.execution_id
        
        # 尝试恢复不存在的快照
        success = self.state_manager.restore_snapshot(execution_id, "nonexistent")
        assert not success


class TestWorkflowState:
    """工作流状态测试类"""
    
    def test_to_dict_and_from_dict(self):
        """测试工作流状态的字典转换往返一致性"""
        # 创建原始状态
        original_state = WorkflowState(
            workflow_id="test_workflow",
            execution_id="test_execution",
            status=WorkflowStatus.RUNNING,
            current_node="task1",
            global_data={"key": "value"},
            start_time=datetime.now()
        )
        
        # 添加节点状态
        node_state = NodeState(
            node_id="task1",
            status=NodeStatus.RUNNING,
            input_data={"input": "data"},
            output_data={"output": "result"},
            start_time=datetime.now()
        )
        original_state.nodes["task1"] = node_state
        
        # 转换为字典
        state_dict = original_state.to_dict()
        
        # 从字典重建状态
        rebuilt_state = WorkflowState.from_dict(state_dict)
        
        # 验证一致性
        assert rebuilt_state.workflow_id == original_state.workflow_id
        assert rebuilt_state.execution_id == original_state.execution_id
        assert rebuilt_state.status == original_state.status
        assert rebuilt_state.current_node == original_state.current_node
        assert rebuilt_state.global_data == original_state.global_data
        assert len(rebuilt_state.nodes) == len(original_state.nodes)
        
        # 验证节点状态
        rebuilt_node = rebuilt_state.nodes["task1"]
        original_node = original_state.nodes["task1"]
        assert rebuilt_node.node_id == original_node.node_id
        assert rebuilt_node.status == original_node.status
        assert rebuilt_node.input_data == original_node.input_data
        assert rebuilt_node.output_data == original_node.output_data


class TestNodeState:
    """节点状态测试类"""
    
    def test_to_dict_and_from_dict(self):
        """测试节点状态的字典转换往返一致性"""
        # 创建原始节点状态
        original_node = NodeState(
            node_id="test_node",
            status=NodeStatus.COMPLETED,
            input_data={"input": "test"},
            output_data={"output": "result"},
            error_info=None,
            start_time=datetime.now(),
            end_time=datetime.now(),
            retry_count=2,
            metadata={"key": "value"}
        )
        
        # 转换为字典
        node_dict = original_node.to_dict()
        
        # 从字典重建
        rebuilt_node = NodeState.from_dict(node_dict)
        
        # 验证一致性
        assert rebuilt_node.node_id == original_node.node_id
        assert rebuilt_node.status == original_node.status
        assert rebuilt_node.input_data == original_node.input_data
        assert rebuilt_node.output_data == original_node.output_data
        assert rebuilt_node.error_info == original_node.error_info
        assert rebuilt_node.retry_count == original_node.retry_count
        assert rebuilt_node.metadata == original_node.metadata
        
        # 时间字段可能有微小差异，检查是否在合理范围内
        assert abs((rebuilt_node.start_time - original_node.start_time).total_seconds()) < 1
        assert abs((rebuilt_node.end_time - original_node.end_time).total_seconds()) < 1