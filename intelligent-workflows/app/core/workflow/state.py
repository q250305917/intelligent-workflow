# -*- coding: utf-8 -*-
"""
工作流状态管理模块

此模块提供工作流执行过程中的状态管理功能，包括：
- 状态定义和验证
- 状态持久化和恢复
- 状态快照和回滚
"""

import json
import uuid
from datetime import datetime
from typing import Dict, Any, Optional, List
from enum import Enum
from pathlib import Path
from dataclasses import dataclass, field, asdict
from langchain_core.messages import BaseMessage
import logging

logger = logging.getLogger(__name__)


class WorkflowStatus(Enum):
    """工作流执行状态枚举"""
    PENDING = "pending"      # 待执行
    RUNNING = "running"      # 执行中  
    PAUSED = "paused"        # 暂停
    COMPLETED = "completed"  # 已完成
    FAILED = "failed"        # 失败
    CANCELLED = "cancelled"  # 已取消


class NodeStatus(Enum):
    """节点执行状态枚举"""
    PENDING = "pending"      # 待执行
    RUNNING = "running"      # 执行中
    COMPLETED = "completed"  # 已完成
    FAILED = "failed"        # 失败
    SKIPPED = "skipped"      # 已跳过


@dataclass
class NodeState:
    """节点状态数据类"""
    node_id: str                                # 节点ID
    status: NodeStatus = NodeStatus.PENDING     # 节点状态
    input_data: Dict[str, Any] = field(default_factory=dict)   # 输入数据
    output_data: Dict[str, Any] = field(default_factory=dict)  # 输出数据
    error_info: Optional[str] = None            # 错误信息
    start_time: Optional[datetime] = None       # 开始时间
    end_time: Optional[datetime] = None         # 结束时间
    retry_count: int = 0                        # 重试次数
    metadata: Dict[str, Any] = field(default_factory=dict)     # 元数据
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        data = asdict(self)
        # 处理枚举类型
        data['status'] = self.status.value
        # 处理时间类型
        if self.start_time:
            data['start_time'] = self.start_time.isoformat()
        if self.end_time:
            data['end_time'] = self.end_time.isoformat()
        return data
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'NodeState':
        """从字典创建NodeState实例"""
        # 处理枚举类型
        if 'status' in data:
            data['status'] = NodeStatus(data['status'])
        # 处理时间类型
        if 'start_time' in data and data['start_time']:
            data['start_time'] = datetime.fromisoformat(data['start_time'])
        if 'end_time' in data and data['end_time']:
            data['end_time'] = datetime.fromisoformat(data['end_time'])
        return cls(**data)


@dataclass
class WorkflowState:
    """工作流状态数据类"""
    workflow_id: str                            # 工作流ID
    execution_id: str = field(default_factory=lambda: str(uuid.uuid4()))  # 执行ID
    status: WorkflowStatus = WorkflowStatus.PENDING  # 工作流状态
    current_node: Optional[str] = None          # 当前执行节点
    nodes: Dict[str, NodeState] = field(default_factory=dict)  # 节点状态集合
    global_data: Dict[str, Any] = field(default_factory=dict)  # 全局数据
    messages: List[BaseMessage] = field(default_factory=list)  # 消息历史
    start_time: Optional[datetime] = None       # 开始时间
    end_time: Optional[datetime] = None         # 结束时间
    error_info: Optional[str] = None            # 错误信息
    metadata: Dict[str, Any] = field(default_factory=dict)     # 元数据
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式，用于序列化"""
        data = {
            'workflow_id': self.workflow_id,
            'execution_id': self.execution_id,
            'status': self.status.value,
            'current_node': self.current_node,
            'nodes': {node_id: node.to_dict() for node_id, node in self.nodes.items()},
            'global_data': self.global_data,
            'messages': [msg.dict() if hasattr(msg, 'dict') else str(msg) for msg in self.messages],
            'start_time': self.start_time.isoformat() if self.start_time else None,
            'end_time': self.end_time.isoformat() if self.end_time else None,
            'error_info': self.error_info,
            'metadata': self.metadata
        }
        return data
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'WorkflowState':
        """从字典创建WorkflowState实例"""
        # 处理枚举类型
        if 'status' in data:
            data['status'] = WorkflowStatus(data['status'])
        
        # 处理节点状态
        if 'nodes' in data:
            data['nodes'] = {
                node_id: NodeState.from_dict(node_data) 
                for node_id, node_data in data['nodes'].items()
            }
        
        # 处理时间类型
        if 'start_time' in data and data['start_time']:
            data['start_time'] = datetime.fromisoformat(data['start_time'])
        if 'end_time' in data and data['end_time']:
            data['end_time'] = datetime.fromisoformat(data['end_time'])
        
        # 暂时简化消息处理（后续可以根据实际需求完善）
        if 'messages' in data:
            data['messages'] = []
        
        return cls(**data)


class StateManager:
    """工作流状态管理器
    
    负责管理工作流执行过程中的状态信息，包括：
    - 状态创建和更新
    - 状态持久化存储
    - 状态快照和恢复
    - 状态历史记录
    """
    
    def __init__(self, storage_path: Optional[str] = None):
        """初始化状态管理器
        
        Args:
            storage_path: 状态存储路径，默认为 ./workflow_states
        """
        self.storage_path = Path(storage_path or "./workflow_states")
        self.storage_path.mkdir(parents=True, exist_ok=True)
        self._states: Dict[str, WorkflowState] = {}
        
        logger.info(f"状态管理器初始化完成，存储路径: {self.storage_path}")
    
    def create_workflow_state(self, workflow_id: str, **kwargs) -> WorkflowState:
        """创建新的工作流状态
        
        Args:
            workflow_id: 工作流ID
            **kwargs: 其他初始化参数
            
        Returns:
            WorkflowState: 新创建的工作流状态
        """
        state = WorkflowState(workflow_id=workflow_id, **kwargs)
        self._states[state.execution_id] = state
        logger.info(f"创建工作流状态: {workflow_id}, 执行ID: {state.execution_id}")
        return state
    
    def get_state(self, execution_id: str) -> Optional[WorkflowState]:
        """获取工作流状态
        
        Args:
            execution_id: 执行ID
            
        Returns:
            WorkflowState: 工作流状态，如果不存在返回None
        """
        if execution_id in self._states:
            return self._states[execution_id]
        
        # 尝试从存储中加载
        return self.load_state(execution_id)
    
    def update_workflow_status(self, execution_id: str, status: WorkflowStatus, 
                             current_node: Optional[str] = None,
                             error_info: Optional[str] = None) -> bool:
        """更新工作流状态
        
        Args:
            execution_id: 执行ID
            status: 新状态
            current_node: 当前节点
            error_info: 错误信息
            
        Returns:
            bool: 更新成功返回True，否则返回False
        """
        state = self.get_state(execution_id)
        if not state:
            logger.error(f"未找到执行ID为 {execution_id} 的工作流状态")
            return False
        
        old_status = state.status
        state.status = status
        
        if current_node is not None:
            state.current_node = current_node
        
        if error_info is not None:
            state.error_info = error_info
        
        # 设置时间戳
        if status == WorkflowStatus.RUNNING and old_status == WorkflowStatus.PENDING:
            state.start_time = datetime.now()
        elif status in [WorkflowStatus.COMPLETED, WorkflowStatus.FAILED, WorkflowStatus.CANCELLED]:
            state.end_time = datetime.now()
        
        logger.info(f"更新工作流状态: {execution_id}, {old_status.value} -> {status.value}")
        return True
    
    def update_node_state(self, execution_id: str, node_id: str,
                         status: NodeStatus, input_data: Optional[Dict[str, Any]] = None,
                         output_data: Optional[Dict[str, Any]] = None,
                         error_info: Optional[str] = None) -> bool:
        """更新节点状态
        
        Args:
            execution_id: 执行ID
            node_id: 节点ID
            status: 节点状态
            input_data: 输入数据
            output_data: 输出数据
            error_info: 错误信息
            
        Returns:
            bool: 更新成功返回True，否则返回False
        """
        workflow_state = self.get_state(execution_id)
        if not workflow_state:
            logger.error(f"未找到执行ID为 {execution_id} 的工作流状态")
            return False
        
        # 如果节点状态不存在，则创建新的
        if node_id not in workflow_state.nodes:
            workflow_state.nodes[node_id] = NodeState(node_id=node_id)
        
        node_state = workflow_state.nodes[node_id]
        old_status = node_state.status
        node_state.status = status
        
        if input_data is not None:
            node_state.input_data.update(input_data)
        
        if output_data is not None:
            node_state.output_data.update(output_data)
        
        if error_info is not None:
            node_state.error_info = error_info
        
        # 设置时间戳
        if status == NodeStatus.RUNNING and old_status == NodeStatus.PENDING:
            node_state.start_time = datetime.now()
        elif status in [NodeStatus.COMPLETED, NodeStatus.FAILED, NodeStatus.SKIPPED]:
            node_state.end_time = datetime.now()
        
        logger.info(f"更新节点状态: {node_id}, {old_status.value} -> {status.value}")
        return True
    
    def save_state(self, execution_id: str) -> bool:
        """保存工作流状态到存储
        
        Args:
            execution_id: 执行ID
            
        Returns:
            bool: 保存成功返回True，否则返回False
        """
        state = self.get_state(execution_id)
        if not state:
            logger.error(f"未找到执行ID为 {execution_id} 的工作流状态")
            return False
        
        try:
            file_path = self.storage_path / f"{execution_id}.json"
            with open(file_path, 'w', encoding='utf-8') as f:
                json.dump(state.to_dict(), f, ensure_ascii=False, indent=2)
            
            logger.info(f"状态保存成功: {file_path}")
            return True
        except Exception as e:
            logger.error(f"状态保存失败: {e}")
            return False
    
    def load_state(self, execution_id: str) -> Optional[WorkflowState]:
        """从存储加载工作流状态
        
        Args:
            execution_id: 执行ID
            
        Returns:
            WorkflowState: 工作流状态，如果加载失败返回None
        """
        try:
            file_path = self.storage_path / f"{execution_id}.json"
            if not file_path.exists():
                return None
            
            with open(file_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            state = WorkflowState.from_dict(data)
            self._states[execution_id] = state
            
            logger.info(f"状态加载成功: {execution_id}")
            return state
        except Exception as e:
            logger.error(f"状态加载失败: {e}")
            return None
    
    def list_executions(self, workflow_id: Optional[str] = None) -> List[str]:
        """列出所有执行ID
        
        Args:
            workflow_id: 可选的工作流ID过滤器
            
        Returns:
            List[str]: 执行ID列表
        """
        execution_ids = []
        
        # 添加内存中的状态
        for exec_id, state in self._states.items():
            if workflow_id is None or state.workflow_id == workflow_id:
                execution_ids.append(exec_id)
        
        # 扫描存储文件
        if self.storage_path.exists():
            for file_path in self.storage_path.glob("*.json"):
                exec_id = file_path.stem
                if exec_id not in execution_ids:
                    # 如果需要按workflow_id过滤，需要加载文件检查
                    if workflow_id is not None:
                        state = self.load_state(exec_id)
                        if state and state.workflow_id == workflow_id:
                            execution_ids.append(exec_id)
                    else:
                        execution_ids.append(exec_id)
        
        return execution_ids
    
    def delete_state(self, execution_id: str) -> bool:
        """删除工作流状态
        
        Args:
            execution_id: 执行ID
            
        Returns:
            bool: 删除成功返回True，否则返回False
        """
        try:
            # 从内存中删除
            if execution_id in self._states:
                del self._states[execution_id]
            
            # 从存储中删除
            file_path = self.storage_path / f"{execution_id}.json"
            if file_path.exists():
                file_path.unlink()
            
            logger.info(f"状态删除成功: {execution_id}")
            return True
        except Exception as e:
            logger.error(f"状态删除失败: {e}")
            return False
    
    def create_snapshot(self, execution_id: str, name: str) -> bool:
        """创建状态快照
        
        Args:
            execution_id: 执行ID
            name: 快照名称
            
        Returns:
            bool: 创建成功返回True，否则返回False
        """
        state = self.get_state(execution_id)
        if not state:
            logger.error(f"未找到执行ID为 {execution_id} 的工作流状态")
            return False
        
        try:
            snapshot_dir = self.storage_path / "snapshots"
            snapshot_dir.mkdir(exist_ok=True)
            
            snapshot_path = snapshot_dir / f"{execution_id}_{name}.json"
            with open(snapshot_path, 'w', encoding='utf-8') as f:
                json.dump(state.to_dict(), f, ensure_ascii=False, indent=2)
            
            logger.info(f"快照创建成功: {snapshot_path}")
            return True
        except Exception as e:
            logger.error(f"快照创建失败: {e}")
            return False
    
    def restore_snapshot(self, execution_id: str, name: str) -> bool:
        """恢复状态快照
        
        Args:
            execution_id: 执行ID
            name: 快照名称
            
        Returns:
            bool: 恢复成功返回True，否则返回False
        """
        try:
            snapshot_dir = self.storage_path / "snapshots"
            snapshot_path = snapshot_dir / f"{execution_id}_{name}.json"
            
            if not snapshot_path.exists():
                logger.error(f"快照不存在: {snapshot_path}")
                return False
            
            with open(snapshot_path, 'r', encoding='utf-8') as f:
                data = json.load(f)
            
            state = WorkflowState.from_dict(data)
            self._states[execution_id] = state
            
            # 保存恢复后的状态
            self.save_state(execution_id)
            
            logger.info(f"快照恢复成功: {execution_id}")
            return True
        except Exception as e:
            logger.error(f"快照恢复失败: {e}")
            return False