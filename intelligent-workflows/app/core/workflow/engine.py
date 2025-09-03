# -*- coding: utf-8 -*-
"""
工作流引擎核心模块

此模块基于LangGraph框架实现工作流引擎，提供：
- 工作流定义和构建
- 工作流执行和调度
- 状态管理和持久化
- 条件分支和循环控制
- 错误处理和重试机制
"""

import asyncio
import logging
from typing import Dict, Any, Optional, List, Callable, Union
from pathlib import Path
from datetime import datetime

from langgraph.graph import StateGraph, MessagesState, START, END
from langgraph.checkpoint.memory import MemorySaver
from langgraph.prebuilt import ToolNode

from .config import WorkflowConfig, NodeConfig, NodeType, EdgeConfig, ConfigParser
from .state import StateManager, WorkflowState, WorkflowStatus, NodeState, NodeStatus
from .nodes import BaseNode, create_node, NodeExecutionError

logger = logging.getLogger(__name__)


class WorkflowEngineError(Exception):
    """工作流引擎错误"""
    pass


class WorkflowEngine:
    """工作流引擎核心类
    
    基于LangGraph StateGraph实现的工作流引擎，支持：
    - 工作流配置文件加载
    - 动态工作流构建
    - 异步执行控制
    - 状态持久化
    - 错误处理和重试
    - 条件分支和循环
    """
    
    def __init__(self, storage_path: Optional[str] = None):
        """初始化工作流引擎
        
        Args:
            storage_path: 状态存储路径
        """
        self.state_manager = StateManager(storage_path)
        self._workflows: Dict[str, WorkflowConfig] = {}
        self._graphs: Dict[str, StateGraph] = {}
        self._node_handlers: Dict[str, Dict[str, BaseNode]] = {}
        
        logger.info("工作流引擎初始化完成")
    
    def load_workflow(self, config_path: Union[str, Path]) -> str:
        """从配置文件加载工作流
        
        Args:
            config_path: 配置文件路径
            
        Returns:
            str: 工作流ID
            
        Raises:
            WorkflowEngineError: 加载失败
        """
        try:
            config = ConfigParser.parse_file(config_path)
            return self.register_workflow(config)
        except Exception as e:
            logger.error(f"工作流配置加载失败: {config_path}, 错误: {e}")
            raise WorkflowEngineError(f"工作流配置加载失败: {e}") from e
    
    def register_workflow(self, config: WorkflowConfig) -> str:
        """注册工作流配置
        
        Args:
            config: 工作流配置
            
        Returns:
            str: 工作流ID
            
        Raises:
            WorkflowEngineError: 注册失败
        """
        try:
            workflow_id = config.id
            
            # 验证配置
            if not config.validate():
                raise ValueError("工作流配置验证失败")
            
            # 构建工作流图
            graph = self._build_graph(config)
            
            # 保存配置和图
            self._workflows[workflow_id] = config
            self._graphs[workflow_id] = graph
            
            logger.info(f"工作流注册成功: {workflow_id}")
            return workflow_id
        
        except Exception as e:
            logger.error(f"工作流注册失败: {config.id}, 错误: {e}")
            raise WorkflowEngineError(f"工作流注册失败: {e}") from e
    
    def _build_graph(self, config: WorkflowConfig) -> StateGraph:
        """构建LangGraph工作流图
        
        Args:
            config: 工作流配置
            
        Returns:
            StateGraph: 构建的工作流图
        """
        workflow_id = config.id
        
        # 创建状态图
        graph = StateGraph(MessagesState)
        
        # 创建节点处理器映射
        node_handlers = {}
        
        # 添加节点
        for node_config in config.nodes:
            try:
                # 创建节点实例
                node = create_node(node_config)
                node_handlers[node_config.id] = node
                
                # 创建节点处理函数
                node_handler = self._create_node_handler(node)
                
                # 添加到图中
                if node_config.type in [NodeType.START, NodeType.END]:
                    # START和END节点特殊处理
                    if node_config.type == NodeType.START:
                        graph.add_node(node_config.id, node_handler)
                        graph.set_entry_point(node_config.id)
                    else:  # END
                        graph.add_node(node_config.id, node_handler)
                        graph.set_finish_point(node_config.id)
                else:
                    graph.add_node(node_config.id, node_handler)
                
                logger.debug(f"添加节点: {node_config.id} ({node_config.type.value})")
            
            except Exception as e:
                logger.error(f"创建节点失败: {node_config.id}, 错误: {e}")
                raise WorkflowEngineError(f"创建节点失败: {node_config.id}, 错误: {e}") from e
        
        # 添加边
        for edge_config in config.edges:
            try:
                if edge_config.condition:
                    # 条件边
                    condition_func = self._create_condition_handler(edge_config.condition)
                    graph.add_conditional_edges(
                        edge_config.from_node,
                        condition_func,
                        {
                            True: edge_config.to_node,
                            False: END  # 默认结束，可以根据需要修改
                        }
                    )
                else:
                    # 普通边
                    graph.add_edge(edge_config.from_node, edge_config.to_node)
                
                logger.debug(f"添加边: {edge_config.from_node} -> {edge_config.to_node}")
            
            except Exception as e:
                logger.error(f"添加边失败: {edge_config.from_node} -> {edge_config.to_node}, 错误: {e}")
                raise WorkflowEngineError(f"添加边失败: {e}") from e
        
        # 保存节点处理器映射
        self._node_handlers[workflow_id] = node_handlers
        
        # 编译图
        try:
            compiled_graph = graph.compile(checkpointer=MemorySaver())
            logger.info(f"工作流图构建完成: {workflow_id}")
            return compiled_graph
        except Exception as e:
            logger.error(f"工作流图编译失败: {workflow_id}, 错误: {e}")
            raise WorkflowEngineError(f"工作流图编译失败: {e}") from e
    
    def _create_node_handler(self, node: BaseNode) -> Callable:
        """创建节点处理函数
        
        Args:
            node: 节点实例
            
        Returns:
            Callable: 节点处理函数
        """
        async def handler(state: MessagesState) -> Dict[str, Any]:
            """节点处理函数"""
            try:
                # 从状态中获取工作流信息
                execution_id = state.get('execution_id')
                if not execution_id:
                    raise NodeExecutionError("缺少执行ID")
                
                # 获取工作流状态
                workflow_state = self.state_manager.get_state(execution_id)
                if not workflow_state:
                    raise NodeExecutionError(f"未找到工作流状态: {execution_id}")
                
                # 更新节点状态为运行中
                self.state_manager.update_node_state(
                    execution_id, node.node_id, NodeStatus.RUNNING
                )
                
                # 执行节点
                result = await node.execute(workflow_state)
                
                # 更新节点状态为完成
                self.state_manager.update_node_state(
                    execution_id, node.node_id, NodeStatus.COMPLETED,
                    output_data=result
                )
                
                # 保存状态
                self.state_manager.save_state(execution_id)
                
                # 返回更新后的状态
                state.update({'node_results': state.get('node_results', {})})
                state['node_results'][node.node_id] = result
                
                return state
            
            except Exception as e:
                logger.error(f"节点执行失败: {node.node_id}, 错误: {e}")
                
                # 更新节点状态为失败
                if execution_id:
                    self.state_manager.update_node_state(
                        execution_id, node.node_id, NodeStatus.FAILED,
                        error_info=str(e)
                    )
                    self.state_manager.save_state(execution_id)
                
                raise NodeExecutionError(f"节点执行失败: {node.node_id}, 错误: {e}") from e
        
        return handler
    
    def _create_condition_handler(self, condition_expr: str) -> Callable:
        """创建条件处理函数
        
        Args:
            condition_expr: 条件表达式
            
        Returns:
            Callable: 条件处理函数
        """
        def condition_handler(state: MessagesState) -> bool:
            """条件处理函数"""
            try:
                # 准备评估上下文
                eval_context = {
                    '__builtins__': {},
                    'True': True,
                    'False': False,
                    'None': None,
                    'state': state,
                    'node_results': state.get('node_results', {})
                }
                
                # 评估条件表达式
                result = eval(condition_expr, eval_context)
                return bool(result)
            
            except Exception as e:
                logger.error(f"条件评估失败: {condition_expr}, 错误: {e}")
                return False
        
        return condition_handler
    
    async def execute_workflow(self, workflow_id: str, initial_data: Optional[Dict[str, Any]] = None,
                             execution_id: Optional[str] = None) -> str:
        """执行工作流
        
        Args:
            workflow_id: 工作流ID
            initial_data: 初始数据
            execution_id: 执行ID，如果不提供将自动生成
            
        Returns:
            str: 执行ID
            
        Raises:
            WorkflowEngineError: 执行失败
        """
        if workflow_id not in self._workflows:
            raise WorkflowEngineError(f"工作流不存在: {workflow_id}")
        
        if workflow_id not in self._graphs:
            raise WorkflowEngineError(f"工作流图未构建: {workflow_id}")
        
        try:
            # 创建或获取工作流状态
            if execution_id:
                workflow_state = self.state_manager.get_state(execution_id)
                if not workflow_state:
                    raise WorkflowEngineError(f"执行状态不存在: {execution_id}")
            else:
                workflow_state = self.state_manager.create_workflow_state(
                    workflow_id=workflow_id,
                    global_data=initial_data or {}
                )
                execution_id = workflow_state.execution_id
            
            # 更新状态为运行中
            self.state_manager.update_workflow_status(execution_id, WorkflowStatus.RUNNING)
            
            logger.info(f"开始执行工作流: {workflow_id}, 执行ID: {execution_id}")
            
            # 准备初始状态
            initial_state = {
                'messages': [],
                'execution_id': execution_id,
                'workflow_id': workflow_id,
                'node_results': {},
                'global_data': workflow_state.global_data
            }
            
            # 获取工作流图
            graph = self._graphs[workflow_id]
            
            # 执行工作流
            config = {"configurable": {"thread_id": execution_id}}
            
            try:
                # 异步执行工作流
                final_state = await graph.ainvoke(initial_state, config=config)
                
                # 更新状态为完成
                self.state_manager.update_workflow_status(execution_id, WorkflowStatus.COMPLETED)
                self.state_manager.save_state(execution_id)
                
                logger.info(f"工作流执行完成: {workflow_id}, 执行ID: {execution_id}")
                return execution_id
            
            except Exception as e:
                # 更新状态为失败
                self.state_manager.update_workflow_status(
                    execution_id, WorkflowStatus.FAILED, error_info=str(e)
                )
                self.state_manager.save_state(execution_id)
                raise e
        
        except Exception as e:
            logger.error(f"工作流执行失败: {workflow_id}, 错误: {e}")
            raise WorkflowEngineError(f"工作流执行失败: {e}") from e
    
    async def pause_workflow(self, execution_id: str) -> bool:
        """暂停工作流执行
        
        Args:
            execution_id: 执行ID
            
        Returns:
            bool: 是否成功暂停
        """
        try:
            success = self.state_manager.update_workflow_status(execution_id, WorkflowStatus.PAUSED)
            if success:
                self.state_manager.save_state(execution_id)
                logger.info(f"工作流暂停成功: {execution_id}")
            return success
        except Exception as e:
            logger.error(f"工作流暂停失败: {execution_id}, 错误: {e}")
            return False
    
    async def resume_workflow(self, execution_id: str) -> bool:
        """恢复工作流执行
        
        Args:
            execution_id: 执行ID
            
        Returns:
            bool: 是否成功恢复
        """
        try:
            workflow_state = self.state_manager.get_state(execution_id)
            if not workflow_state:
                logger.error(f"未找到工作流状态: {execution_id}")
                return False
            
            if workflow_state.status != WorkflowStatus.PAUSED:
                logger.error(f"工作流状态不是暂停状态: {execution_id}, 当前状态: {workflow_state.status.value}")
                return False
            
            # 恢复执行
            await self.execute_workflow(workflow_state.workflow_id, execution_id=execution_id)
            return True
        
        except Exception as e:
            logger.error(f"工作流恢复失败: {execution_id}, 错误: {e}")
            return False
    
    async def cancel_workflow(self, execution_id: str) -> bool:
        """取消工作流执行
        
        Args:
            execution_id: 执行ID
            
        Returns:
            bool: 是否成功取消
        """
        try:
            success = self.state_manager.update_workflow_status(execution_id, WorkflowStatus.CANCELLED)
            if success:
                self.state_manager.save_state(execution_id)
                logger.info(f"工作流取消成功: {execution_id}")
            return success
        except Exception as e:
            logger.error(f"工作流取消失败: {execution_id}, 错误: {e}")
            return False
    
    def get_workflow_status(self, execution_id: str) -> Optional[WorkflowState]:
        """获取工作流执行状态
        
        Args:
            execution_id: 执行ID
            
        Returns:
            WorkflowState: 工作流状态，不存在返回None
        """
        return self.state_manager.get_state(execution_id)
    
    def list_workflows(self) -> List[str]:
        """列出所有已注册的工作流
        
        Returns:
            List[str]: 工作流ID列表
        """
        return list(self._workflows.keys())
    
    def get_workflow_config(self, workflow_id: str) -> Optional[WorkflowConfig]:
        """获取工作流配置
        
        Args:
            workflow_id: 工作流ID
            
        Returns:
            WorkflowConfig: 工作流配置，不存在返回None
        """
        return self._workflows.get(workflow_id)
    
    def list_executions(self, workflow_id: Optional[str] = None) -> List[str]:
        """列出工作流执行记录
        
        Args:
            workflow_id: 可选的工作流ID过滤器
            
        Returns:
            List[str]: 执行ID列表
        """
        return self.state_manager.list_executions(workflow_id)
    
    def delete_workflow(self, workflow_id: str) -> bool:
        """删除工作流
        
        Args:
            workflow_id: 工作流ID
            
        Returns:
            bool: 是否成功删除
        """
        try:
            if workflow_id in self._workflows:
                del self._workflows[workflow_id]
            
            if workflow_id in self._graphs:
                del self._graphs[workflow_id]
            
            if workflow_id in self._node_handlers:
                del self._node_handlers[workflow_id]
            
            logger.info(f"工作流删除成功: {workflow_id}")
            return True
        
        except Exception as e:
            logger.error(f"工作流删除失败: {workflow_id}, 错误: {e}")
            return False
    
    def create_sample_workflow(self) -> str:
        """创建示例工作流
        
        Returns:
            str: 示例工作流ID
        """
        config = ConfigParser.create_sample_config()
        return self.register_workflow(config)
    
    def export_workflow_config(self, workflow_id: str, file_path: Union[str, Path],
                             format: str = 'yaml') -> bool:
        """导出工作流配置
        
        Args:
            workflow_id: 工作流ID
            file_path: 导出路径
            format: 文件格式
            
        Returns:
            bool: 是否成功导出
        """
        try:
            config = self.get_workflow_config(workflow_id)
            if not config:
                logger.error(f"工作流不存在: {workflow_id}")
                return False
            
            ConfigParser.save_config(config, file_path, format)
            logger.info(f"工作流配置导出成功: {workflow_id} -> {file_path}")
            return True
        
        except Exception as e:
            logger.error(f"工作流配置导出失败: {workflow_id}, 错误: {e}")
            return False
    
    async def validate_workflow(self, workflow_id: str) -> Dict[str, Any]:
        """验证工作流配置
        
        Args:
            workflow_id: 工作流ID
            
        Returns:
            Dict[str, Any]: 验证结果
        """
        if workflow_id not in self._workflows:
            return {
                'valid': False,
                'errors': [f'工作流不存在: {workflow_id}']
            }
        
        config = self._workflows[workflow_id]
        errors = []
        warnings = []
        
        try:
            # 基础配置验证
            if not config.validate():
                errors.append('基础配置验证失败')
            
            # 检查节点连通性
            nodes_set = {node.id for node in config.nodes}
            start_nodes = []
            end_nodes = []
            
            for node in config.nodes:
                if node.type == NodeType.START:
                    start_nodes.append(node.id)
                elif node.type == NodeType.END:
                    end_nodes.append(node.id)
            
            if not start_nodes:
                warnings.append('没有找到开始节点')
            elif len(start_nodes) > 1:
                warnings.append('存在多个开始节点')
            
            if not end_nodes:
                warnings.append('没有找到结束节点')
            
            # 检查边的有效性
            for edge in config.edges:
                if edge.from_node not in nodes_set:
                    errors.append(f'边的源节点不存在: {edge.from_node}')
                if edge.to_node not in nodes_set:
                    errors.append(f'边的目标节点不存在: {edge.to_node}')
            
            # 检查是否存在孤立节点
            connected_nodes = set()
            for edge in config.edges:
                connected_nodes.add(edge.from_node)
                connected_nodes.add(edge.to_node)
            
            isolated_nodes = nodes_set - connected_nodes
            if isolated_nodes:
                warnings.append(f'存在孤立节点: {list(isolated_nodes)}')
            
            return {
                'valid': len(errors) == 0,
                'errors': errors,
                'warnings': warnings
            }
        
        except Exception as e:
            logger.error(f"工作流验证失败: {workflow_id}, 错误: {e}")
            return {
                'valid': False,
                'errors': [f'验证过程出错: {e}'],
                'warnings': warnings
            }
    
    def get_workflow_statistics(self, workflow_id: Optional[str] = None) -> Dict[str, Any]:
        """获取工作流执行统计信息
        
        Args:
            workflow_id: 可选的工作流ID过滤器
            
        Returns:
            Dict[str, Any]: 统计信息
        """
        try:
            executions = self.list_executions(workflow_id)
            
            stats = {
                'total_executions': len(executions),
                'status_counts': {},
                'success_rate': 0.0,
                'avg_execution_time': 0.0,
                'workflows': len(self._workflows) if not workflow_id else 1
            }
            
            if executions:
                status_counts = {}
                execution_times = []
                
                for exec_id in executions:
                    state = self.state_manager.get_state(exec_id)
                    if state:
                        status = state.status.value
                        status_counts[status] = status_counts.get(status, 0) + 1
                        
                        # 计算执行时间
                        if state.start_time and state.end_time:
                            duration = (state.end_time - state.start_time).total_seconds()
                            execution_times.append(duration)
                
                stats['status_counts'] = status_counts
                
                # 计算成功率
                completed = status_counts.get('completed', 0)
                if stats['total_executions'] > 0:
                    stats['success_rate'] = completed / stats['total_executions']
                
                # 计算平均执行时间
                if execution_times:
                    stats['avg_execution_time'] = sum(execution_times) / len(execution_times)
            
            return stats
        
        except Exception as e:
            logger.error(f"获取统计信息失败: {e}")
            return {
                'error': str(e),
                'total_executions': 0,
                'workflows': len(self._workflows)
            }