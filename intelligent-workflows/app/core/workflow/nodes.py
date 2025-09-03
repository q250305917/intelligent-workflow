# -*- coding: utf-8 -*-
"""
工作流节点模块

此模块提供工作流中各种类型节点的实现，包括：
- BaseNode: 基础节点抽象类
- TaskNode: 任务执行节点
- ConditionNode: 条件判断节点
- ParallelNode: 并行执行节点
- LoopNode: 循环执行节点
- MergeNode: 合并节点
"""

import asyncio
import traceback
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional, List, Callable, Union
from datetime import datetime
import logging

from .config import NodeConfig, NodeType
from .state import WorkflowState, NodeState, NodeStatus

logger = logging.getLogger(__name__)


class NodeExecutionError(Exception):
    """节点执行错误"""
    pass


class BaseNode(ABC):
    """基础节点抽象类
    
    定义了工作流节点的基本接口和通用功能，包括：
    - 节点执行逻辑
    - 错误处理和重试机制
    - 超时控制
    - 状态管理
    """
    
    def __init__(self, config: NodeConfig):
        """初始化基础节点
        
        Args:
            config: 节点配置
        """
        self.config = config
        self.node_id = config.id
        self.name = config.name
        self.node_type = config.type
        self.parameters = config.parameters or {}
        self.retry_config = config.retry_config or {}
        self.timeout = config.timeout
        self.depends_on = config.depends_on or []
        
        # 默认重试配置
        self.max_retries = self.retry_config.get('max_retries', 3)
        self.retry_delay = self.retry_config.get('retry_delay', 1)
        self.backoff_factor = self.retry_config.get('backoff_factor', 2)
        
        logger.info(f"节点初始化完成: {self.node_id} ({self.node_type.value})")
    
    async def execute(self, state: WorkflowState, **kwargs) -> Dict[str, Any]:
        """执行节点
        
        Args:
            state: 工作流状态
            **kwargs: 额外的执行参数
            
        Returns:
            Dict[str, Any]: 节点执行结果
            
        Raises:
            NodeExecutionError: 节点执行失败
        """
        logger.info(f"开始执行节点: {self.node_id}")
        
        # 检查依赖
        if not self._check_dependencies(state):
            raise NodeExecutionError(f"节点依赖检查失败: {self.node_id}")
        
        # 准备执行上下文
        context = self._prepare_context(state, **kwargs)
        
        # 执行节点逻辑（带重试机制）
        result = await self._execute_with_retry(context, state)
        
        logger.info(f"节点执行完成: {self.node_id}")
        return result
    
    @abstractmethod
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """具体的节点执行逻辑，由子类实现
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 节点执行结果
        """
        pass
    
    def _check_dependencies(self, state: WorkflowState) -> bool:
        """检查节点依赖是否满足
        
        Args:
            state: 工作流状态
            
        Returns:
            bool: 依赖是否满足
        """
        if not self.depends_on:
            return True
        
        for dep_node_id in self.depends_on:
            if dep_node_id not in state.nodes:
                logger.error(f"依赖节点不存在: {dep_node_id}")
                return False
            
            dep_node_state = state.nodes[dep_node_id]
            if dep_node_state.status != NodeStatus.COMPLETED:
                logger.error(f"依赖节点未完成: {dep_node_id}, 状态: {dep_node_state.status.value}")
                return False
        
        return True
    
    def _prepare_context(self, state: WorkflowState, **kwargs) -> Dict[str, Any]:
        """准备节点执行上下文
        
        Args:
            state: 工作流状态
            **kwargs: 额外参数
            
        Returns:
            Dict[str, Any]: 执行上下文
        """
        # 构建node_results字典，包含所有已完成节点的输出
        node_results = {}
        for node_id, node_state in state.nodes.items():
            if node_state.status == NodeStatus.COMPLETED:
                node_results[node_id] = node_state.output_data
        
        context = {
            'node_id': self.node_id,
            'parameters': self.parameters.copy(),
            'global_data': state.global_data,
            'workflow_id': state.workflow_id,
            'execution_id': state.execution_id,
            'node_results': node_results  # 添加节点结果字典
        }
        
        # 添加依赖节点的输出数据
        for dep_node_id in self.depends_on:
            if dep_node_id in state.nodes:
                dep_output = state.nodes[dep_node_id].output_data
                context[f'{dep_node_id}_output'] = dep_output
        
        # 添加额外参数
        context.update(kwargs)
        
        return context
    
    async def _execute_with_retry(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """带重试机制的节点执行
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 执行结果
            
        Raises:
            NodeExecutionError: 重试耗尽后仍然失败
        """
        retry_count = 0
        last_error = None
        
        while retry_count <= self.max_retries:
            try:
                # 执行节点逻辑
                if self.timeout:
                    result = await asyncio.wait_for(
                        self._execute_impl(context, state),
                        timeout=self.timeout
                    )
                else:
                    result = await self._execute_impl(context, state)
                
                # 执行成功
                if retry_count > 0:
                    logger.info(f"节点重试成功: {self.node_id}, 重试次数: {retry_count}")
                
                return result
                
            except Exception as e:
                last_error = e
                retry_count += 1
                
                if retry_count <= self.max_retries:
                    # 计算延迟时间
                    delay = self.retry_delay * (self.backoff_factor ** (retry_count - 1))
                    logger.warning(f"节点执行失败，准备重试: {self.node_id}, "
                                 f"重试次数: {retry_count}/{self.max_retries}, "
                                 f"延迟: {delay}秒, 错误: {e}")
                    
                    # 等待后重试
                    await asyncio.sleep(delay)
                else:
                    # 重试耗尽
                    logger.error(f"节点重试耗尽: {self.node_id}, 错误: {e}")
                    error_info = f"重试耗尽 ({retry_count-1}次): {str(e)}"
                    
                    # 添加堆栈跟踪信息
                    if logger.isEnabledFor(logging.DEBUG):
                        error_info += f"\n{traceback.format_exc()}"
                    
                    raise NodeExecutionError(error_info) from e
    
    def get_output_schema(self) -> Optional[Dict[str, Any]]:
        """获取节点输出数据结构定义
        
        Returns:
            Dict[str, Any]: 输出数据结构，如果没有定义返回None
        """
        return None
    
    def validate_input(self, context: Dict[str, Any]) -> bool:
        """验证输入数据
        
        Args:
            context: 输入上下文
            
        Returns:
            bool: 验证是否通过
        """
        return True
    
    def validate_output(self, result: Dict[str, Any]) -> bool:
        """验证输出数据
        
        Args:
            result: 输出结果
            
        Returns:
            bool: 验证是否通过
        """
        return True


class TaskNode(BaseNode):
    """任务执行节点
    
    用于执行具体的业务逻辑任务，支持：
    - 自定义处理函数
    - 参数传递
    - 结果返回
    """
    
    def __init__(self, config: NodeConfig, handler: Optional[Callable] = None):
        """初始化任务节点
        
        Args:
            config: 节点配置
            handler: 自定义处理函数
        """
        super().__init__(config)
        self.handler = handler
        
        # 如果配置中指定了处理函数，尝试动态加载
        if not self.handler and config.handler:
            self.handler = self._load_handler(config.handler)
    
    def _load_handler(self, handler_path: str) -> Optional[Callable]:
        """动态加载处理函数
        
        Args:
            handler_path: 处理函数路径，格式: module.function
            
        Returns:
            Callable: 处理函数，加载失败返回None
        """
        try:
            module_path, function_name = handler_path.rsplit('.', 1)
            module = __import__(module_path, fromlist=[function_name])
            handler = getattr(module, function_name)
            
            logger.info(f"动态加载处理函数成功: {handler_path}")
            return handler
        except Exception as e:
            logger.error(f"动态加载处理函数失败: {handler_path}, 错误: {e}")
            return None
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行任务节点
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 执行结果
        """
        if not self.handler:
            # 如果没有指定处理函数，返回默认结果
            logger.warning(f"任务节点未指定处理函数: {self.node_id}")
            return {
                'status': 'success',
                'message': f'任务节点 {self.node_id} 执行完成（无处理函数）',
                'timestamp': datetime.now().isoformat()
            }
        
        try:
            # 调用处理函数
            if asyncio.iscoroutinefunction(self.handler):
                result = await self.handler(context)
            else:
                result = self.handler(context)
            
            # 确保返回字典格式
            if not isinstance(result, dict):
                result = {'result': result}
            
            result['timestamp'] = datetime.now().isoformat()
            return result
            
        except Exception as e:
            logger.error(f"任务节点执行失败: {self.node_id}, 错误: {e}")
            raise NodeExecutionError(f"任务执行失败: {e}") from e


class ConditionNode(BaseNode):
    """条件判断节点
    
    用于根据条件表达式进行分支判断，支持：
    - 条件表达式求值
    - 多分支路径
    - 动态条件判断
    """
    
    def __init__(self, config: NodeConfig):
        """初始化条件节点"""
        super().__init__(config)
        self.conditions = config.conditions or {}
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行条件判断
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 判断结果
        """
        results = {}
        
        for condition_name, condition_expr in self.conditions.items():
            try:
                # 评估条件表达式
                result = self._evaluate_condition(condition_expr, context)
                results[condition_name] = result
                logger.debug(f"条件评估: {condition_name} = {result}")
            except Exception as e:
                logger.error(f"条件评估失败: {condition_name}, 表达式: {condition_expr}, 错误: {e}")
                results[condition_name] = False
        
        return {
            'conditions': results,
            'timestamp': datetime.now().isoformat()
        }
    
    def _evaluate_condition(self, condition_expr: str, context: Dict[str, Any]) -> bool:
        """评估条件表达式
        
        Args:
            condition_expr: 条件表达式
            context: 评估上下文
            
        Returns:
            bool: 条件评估结果
        """
        try:
            # 简单的条件表达式评估（可以根据需要扩展）
            # 这里只是一个基础实现，实际项目中可能需要更复杂的表达式解析
            
            # 准备安全的评估环境，包含必要的内置函数
            safe_dict = {
                '__builtins__': {
                    'len': len,
                    'str': str,
                    'int': int,
                    'float': float,
                    'bool': bool,
                    'min': min,
                    'max': max,
                    'sum': sum,
                    'abs': abs,
                    'round': round
                },
                'True': True,
                'False': False,
                'None': None
            }
            safe_dict.update(context)
            
            # 评估表达式
            result = eval(condition_expr, safe_dict)
            return bool(result)
        except Exception as e:
            logger.error(f"条件表达式评估失败: {condition_expr}, 错误: {e}")
            return False


class ParallelNode(BaseNode):
    """并行执行节点
    
    用于并行执行多个子任务，支持：
    - 任务并行执行
    - 结果聚合
    - 部分失败处理
    """
    
    def __init__(self, config: NodeConfig, child_nodes: List[BaseNode] = None):
        """初始化并行节点
        
        Args:
            config: 节点配置
            child_nodes: 子节点列表
        """
        super().__init__(config)
        self.child_nodes = child_nodes or []
        self.fail_fast = self.parameters.get('fail_fast', True)  # 是否快速失败
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """并行执行子节点
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 并行执行结果
        """
        if not self.child_nodes:
            logger.warning(f"并行节点没有子节点: {self.node_id}")
            return {
                'results': {},
                'success_count': 0,
                'failed_count': 0,
                'timestamp': datetime.now().isoformat()
            }
        
        # 创建并行任务
        tasks = []
        for child_node in self.child_nodes:
            task = asyncio.create_task(child_node.execute(state, **context))
            tasks.append((child_node.node_id, task))
        
        results = {}
        success_count = 0
        failed_count = 0
        
        if self.fail_fast:
            # 快速失败模式：任何一个任务失败立即停止
            try:
                for node_id, task in tasks:
                    result = await task
                    results[node_id] = result
                    success_count += 1
            except Exception as e:
                # 取消其他任务
                for _, task in tasks:
                    if not task.done():
                        task.cancel()
                raise NodeExecutionError(f"并行执行失败（快速失败模式）: {e}") from e
        else:
            # 容错模式：等待所有任务完成
            for node_id, task in tasks:
                try:
                    result = await task
                    results[node_id] = result
                    success_count += 1
                except Exception as e:
                    logger.error(f"子节点执行失败: {node_id}, 错误: {e}")
                    results[node_id] = {'error': str(e)}
                    failed_count += 1
        
        return {
            'results': results,
            'success_count': success_count,
            'failed_count': failed_count,
            'timestamp': datetime.now().isoformat()
        }


class LoopNode(BaseNode):
    """循环执行节点
    
    用于循环执行子任务，支持：
    - 条件循环
    - 次数循环
    - 迭代数据循环
    """
    
    def __init__(self, config: NodeConfig, body_node: Optional[BaseNode] = None):
        """初始化循环节点
        
        Args:
            config: 节点配置
            body_node: 循环体节点
        """
        super().__init__(config)
        self.body_node = body_node
        self.loop_type = self.parameters.get('loop_type', 'condition')  # condition, count, data
        self.max_iterations = self.parameters.get('max_iterations', 100)
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行循环
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 循环执行结果
        """
        if not self.body_node:
            raise NodeExecutionError(f"循环节点缺少循环体: {self.node_id}")
        
        results = []
        iteration = 0
        
        while iteration < self.max_iterations:
            try:
                # 检查循环条件
                if not self._should_continue(context, iteration, results):
                    break
                
                # 准备迭代上下文
                iter_context = context.copy()
                iter_context['iteration'] = iteration
                iter_context['previous_results'] = results
                
                # 执行循环体
                result = await self.body_node.execute(state, **iter_context)
                results.append(result)
                
                iteration += 1
                
            except Exception as e:
                logger.error(f"循环执行失败，迭代: {iteration}, 错误: {e}")
                # 根据配置决定是否继续循环
                if self.parameters.get('continue_on_error', False):
                    results.append({'error': str(e), 'iteration': iteration})
                    iteration += 1
                else:
                    raise NodeExecutionError(f"循环执行失败: {e}") from e
        
        return {
            'results': results,
            'iterations': iteration,
            'timestamp': datetime.now().isoformat()
        }
    
    def _should_continue(self, context: Dict[str, Any], iteration: int, results: List[Dict[str, Any]]) -> bool:
        """判断是否继续循环
        
        Args:
            context: 执行上下文
            iteration: 当前迭代次数
            results: 已有结果列表
            
        Returns:
            bool: 是否继续循环
        """
        if self.loop_type == 'count':
            # 按次数循环
            count = self.parameters.get('count', 1)
            return iteration < count
        
        elif self.loop_type == 'condition':
            # 按条件循环
            condition_expr = self.parameters.get('condition', 'False')
            try:
                # 准备安全的评估环境
                safe_globals = {
                    '__builtins__': {
                        'len': len,
                        'str': str,
                        'int': int,
                        'float': float,
                        'bool': bool,
                        'min': min,
                        'max': max,
                        'sum': sum,
                        'abs': abs,
                        'round': round
                    }
                }
                
                eval_context = context.copy()
                eval_context.update({
                    'iteration': iteration,
                    'results': results,
                    'True': True,
                    'False': False,
                    'None': None
                })
                
                return bool(eval(condition_expr, safe_globals, eval_context))
            except Exception as e:
                logger.error(f"循环条件评估失败: {condition_expr}, 错误: {e}")
                return False
        
        elif self.loop_type == 'data':
            # 按数据迭代循环
            data_key = self.parameters.get('data_key', 'items')
            data_list = context.get(data_key, [])
            return iteration < len(data_list)
        
        return False


class MergeNode(BaseNode):
    """合并节点
    
    用于合并多个输入分支的结果，支持：
    - 数据聚合
    - 结果合并
    - 同步等待
    """
    
    def __init__(self, config: NodeConfig):
        """初始化合并节点"""
        super().__init__(config)
        self.merge_strategy = self.parameters.get('merge_strategy', 'collect')  # collect, merge, aggregate
    
    async def _execute_impl(self, context: Dict[str, Any], state: WorkflowState) -> Dict[str, Any]:
        """执行结果合并
        
        Args:
            context: 执行上下文
            state: 工作流状态
            
        Returns:
            Dict[str, Any]: 合并结果
        """
        # 收集依赖节点的输出
        input_data = {}
        for dep_node_id in self.depends_on:
            if dep_node_id in state.nodes:
                input_data[dep_node_id] = state.nodes[dep_node_id].output_data
        
        # 根据合并策略处理数据
        if self.merge_strategy == 'collect':
            # 简单收集所有输入
            result = {
                'inputs': input_data,
                'count': len(input_data)
            }
        
        elif self.merge_strategy == 'merge':
            # 合并所有字典数据
            merged_data = {}
            for node_id, data in input_data.items():
                if isinstance(data, dict):
                    merged_data.update(data)
                else:
                    merged_data[node_id] = data
            result = merged_data
        
        elif self.merge_strategy == 'aggregate':
            # 聚合数值数据
            values = []
            for data in input_data.values():
                if isinstance(data, dict) and 'value' in data:
                    values.append(data['value'])
                elif isinstance(data, (int, float)):
                    values.append(data)
            
            result = {
                'values': values,
                'sum': sum(values) if values else 0,
                'avg': sum(values) / len(values) if values else 0,
                'count': len(values)
            }
        
        else:
            result = {'inputs': input_data}
        
        result['timestamp'] = datetime.now().isoformat()
        return result


# 节点工厂函数
def create_node(config: NodeConfig, **kwargs) -> BaseNode:
    """创建节点实例
    
    Args:
        config: 节点配置
        **kwargs: 额外参数
        
    Returns:
        BaseNode: 节点实例
        
    Raises:
        ValueError: 不支持的节点类型
    """
    node_type = config.type
    
    if node_type == NodeType.TASK:
        return TaskNode(config, handler=kwargs.get('handler'))
    elif node_type == NodeType.CONDITION:
        return ConditionNode(config)
    elif node_type == NodeType.PARALLEL:
        return ParallelNode(config, child_nodes=kwargs.get('child_nodes'))
    elif node_type == NodeType.LOOP:
        return LoopNode(config, body_node=kwargs.get('body_node'))
    elif node_type == NodeType.MERGE:
        return MergeNode(config)
    else:
        # 对于START和END节点，使用基础的TaskNode
        return TaskNode(config)
    
    raise ValueError(f"不支持的节点类型: {node_type}")