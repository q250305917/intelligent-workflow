# -*- coding: utf-8 -*-
"""
工作流节点测试模块

测试各种类型节点的功能，包括：
- BaseNode基础功能
- TaskNode任务执行
- ConditionNode条件判断
- ParallelNode并行执行
- LoopNode循环执行
- MergeNode合并节点
"""

import pytest
import asyncio
from unittest.mock import Mock, AsyncMock
from datetime import datetime

from app.core.workflow.nodes import (
    BaseNode, TaskNode, ConditionNode, ParallelNode, 
    LoopNode, MergeNode, create_node, NodeExecutionError
)
from app.core.workflow.config import NodeConfig, NodeType
from app.core.workflow.state import WorkflowState, NodeState, NodeStatus


class TestTaskNode:
    """任务节点测试类"""
    
    @pytest.mark.asyncio
    async def test_task_node_with_handler(self):
        """测试带处理函数的任务节点"""
        # 创建模拟处理函数
        async def mock_handler(context):
            return {
                "status": "success",
                "result": context.get("parameters", {}).get("param1", "default")
            }
        
        # 创建节点配置
        config = NodeConfig(
            id="test_task",
            name="测试任务",
            type=NodeType.TASK,
            parameters={"param1": "test_value"}
        )
        
        # 创建任务节点
        task_node = TaskNode(config, handler=mock_handler)
        
        # 创建工作流状态
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行节点
        result = await task_node.execute(workflow_state)
        
        # 验证结果
        assert result["status"] == "success"
        assert result["result"] == "test_value"
        assert "timestamp" in result
    
    @pytest.mark.asyncio
    async def test_task_node_without_handler(self):
        """测试没有处理函数的任务节点"""
        config = NodeConfig(
            id="no_handler_task",
            name="无处理函数任务",
            type=NodeType.TASK
        )
        
        task_node = TaskNode(config)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行节点
        result = await task_node.execute(workflow_state)
        
        # 验证默认结果
        assert result["status"] == "success"
        assert "无处理函数" in result["message"]
        assert "timestamp" in result
    
    @pytest.mark.asyncio
    async def test_task_node_with_dependencies(self):
        """测试带依赖的任务节点"""
        config = NodeConfig(
            id="dependent_task",
            name="依赖任务",
            type=NodeType.TASK,
            depends_on=["dep1", "dep2"]
        )
        
        # 创建模拟处理函数
        async def handler_with_deps(context):
            dep1_output = context.get("dep1_output", {})
            dep2_output = context.get("dep2_output", {})
            return {
                "status": "success",
                "dep1_result": dep1_output.get("result"),
                "dep2_result": dep2_output.get("result")
            }
        
        task_node = TaskNode(config, handler=handler_with_deps)
        
        # 创建工作流状态，包含依赖节点的结果
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        workflow_state.nodes["dep1"] = NodeState(
            node_id="dep1",
            status=NodeStatus.COMPLETED,
            output_data={"result": "dep1_value"}
        )
        workflow_state.nodes["dep2"] = NodeState(
            node_id="dep2", 
            status=NodeStatus.COMPLETED,
            output_data={"result": "dep2_value"}
        )
        
        # 执行节点
        result = await task_node.execute(workflow_state)
        
        # 验证结果包含依赖输出
        assert result["dep1_result"] == "dep1_value"
        assert result["dep2_result"] == "dep2_value"
    
    @pytest.mark.asyncio
    async def test_task_node_dependency_failure(self):
        """测试依赖检查失败"""
        config = NodeConfig(
            id="dependent_task",
            name="依赖任务",
            type=NodeType.TASK,
            depends_on=["missing_dep"]
        )
        
        task_node = TaskNode(config)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行节点应该失败，因为依赖不存在
        with pytest.raises(NodeExecutionError, match="节点依赖检查失败"):
            await task_node.execute(workflow_state)
    
    @pytest.mark.asyncio
    async def test_task_node_with_retry(self):
        """测试任务节点重试机制"""
        call_count = 0
        
        async def failing_handler(context):
            nonlocal call_count
            call_count += 1
            if call_count < 3:  # 前两次调用失败
                raise RuntimeError(f"Call {call_count} failed")
            return {"status": "success", "calls": call_count}
        
        config = NodeConfig(
            id="retry_task",
            name="重试任务",
            type=NodeType.TASK,
            retry_config={
                "max_retries": 3,
                "retry_delay": 0.01,  # 很短的延迟以加快测试
                "backoff_factor": 1
            }
        )
        
        task_node = TaskNode(config, handler=failing_handler)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行节点，应该在第3次尝试时成功
        result = await task_node.execute(workflow_state)
        
        assert result["status"] == "success"
        assert result["calls"] == 3
    
    @pytest.mark.asyncio
    async def test_task_node_retry_exhausted(self):
        """测试重试耗尽"""
        async def always_failing_handler(context):
            raise RuntimeError("Always fails")
        
        config = NodeConfig(
            id="always_fail_task",
            name="总是失败的任务",
            type=NodeType.TASK,
            retry_config={
                "max_retries": 2,
                "retry_delay": 0.01,
                "backoff_factor": 1
            }
        )
        
        task_node = TaskNode(config, handler=always_failing_handler)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行应该失败，重试耗尽
        with pytest.raises(NodeExecutionError, match="重试耗尽"):
            await task_node.execute(workflow_state)
    
    @pytest.mark.asyncio
    async def test_task_node_timeout(self):
        """测试任务节点超时"""
        async def slow_handler(context):
            await asyncio.sleep(1)  # 睡眠1秒
            return {"status": "success"}
        
        config = NodeConfig(
            id="slow_task",
            name="慢任务",
            type=NodeType.TASK,
            timeout=0.1  # 100毫秒超时
        )
        
        task_node = TaskNode(config, handler=slow_handler)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行应该因超时而失败
        with pytest.raises(NodeExecutionError):
            await task_node.execute(workflow_state)


class TestConditionNode:
    """条件节点测试类"""
    
    @pytest.mark.asyncio
    async def test_condition_node_simple(self):
        """测试简单条件判断"""
        config = NodeConfig(
            id="condition1",
            name="条件1",
            type=NodeType.CONDITION,
            conditions={
                "is_positive": "global_data.get('value', 0) > 0",
                "is_even": "global_data.get('value', 0) % 2 == 0"
            }
        )
        
        condition_node = ConditionNode(config)
        
        # 创建包含测试数据的工作流状态
        workflow_state = WorkflowState(
            workflow_id="test",
            execution_id="exec1",
            global_data={"value": 4}
        )
        
        # 执行条件节点
        result = await condition_node.execute(workflow_state)
        
        # 验证结果
        assert result["conditions"]["is_positive"] is True
        assert result["conditions"]["is_even"] is True
    
    @pytest.mark.asyncio
    async def test_condition_node_with_node_results(self):
        """测试使用节点结果的条件判断"""
        config = NodeConfig(
            id="condition2",
            name="条件2",
            type=NodeType.CONDITION,
            conditions={
                "task_success": "node_results.get('task1', {}).get('status') == 'success'",
                "has_data": "len(node_results.get('task1', {}).get('data', [])) > 0"
            },
            depends_on=["task1"]
        )
        
        condition_node = ConditionNode(config)
        
        # 创建工作流状态，包含task1的结果
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        workflow_state.nodes["task1"] = NodeState(
            node_id="task1",
            status=NodeStatus.COMPLETED,
            output_data={"status": "success", "data": [1, 2, 3]}
        )
        
        # 执行条件节点
        result = await condition_node.execute(workflow_state)
        
        # 验证结果
        assert result["conditions"]["task_success"] is True
        assert result["conditions"]["has_data"] is True
    
    @pytest.mark.asyncio
    async def test_condition_node_invalid_expression(self):
        """测试无效表达式处理"""
        config = NodeConfig(
            id="bad_condition",
            name="坏条件",
            type=NodeType.CONDITION,
            conditions={
                "valid": "True",
                "invalid": "undefined_variable + 1"  # 这会引发错误
            }
        )
        
        condition_node = ConditionNode(config)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行条件节点
        result = await condition_node.execute(workflow_state)
        
        # 验证结果：有效条件应该成功，无效条件应该返回False
        assert result["conditions"]["valid"] is True
        assert result["conditions"]["invalid"] is False


class TestParallelNode:
    """并行节点测试类"""
    
    @pytest.mark.asyncio
    async def test_parallel_node_success(self):
        """测试成功的并行执行"""
        # 创建子任务节点
        child1_config = NodeConfig(id="child1", name="子任务1", type=NodeType.TASK)
        child2_config = NodeConfig(id="child2", name="子任务2", type=NodeType.TASK)
        
        async def handler1(context):
            await asyncio.sleep(0.1)
            return {"result": "child1_done"}
        
        async def handler2(context):
            await asyncio.sleep(0.1)
            return {"result": "child2_done"}
        
        child1 = TaskNode(child1_config, handler=handler1)
        child2 = TaskNode(child2_config, handler=handler2)
        
        # 创建并行节点
        parallel_config = NodeConfig(
            id="parallel1",
            name="并行任务",
            type=NodeType.PARALLEL
        )
        
        parallel_node = ParallelNode(parallel_config, child_nodes=[child1, child2])
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行并行节点
        result = await parallel_node.execute(workflow_state)
        
        # 验证结果
        assert result["success_count"] == 2
        assert result["failed_count"] == 0
        assert "child1" in result["results"]
        assert "child2" in result["results"]
        assert result["results"]["child1"]["result"] == "child1_done"
        assert result["results"]["child2"]["result"] == "child2_done"
    
    @pytest.mark.asyncio
    async def test_parallel_node_fail_fast(self):
        """测试快速失败模式的并行执行"""
        # 创建子任务节点，其中一个会失败
        child1_config = NodeConfig(id="child1", name="子任务1", type=NodeType.TASK)
        child2_config = NodeConfig(id="child2", name="子任务2", type=NodeType.TASK)
        
        async def success_handler(context):
            await asyncio.sleep(0.5)  # 较长时间
            return {"result": "success"}
        
        async def fail_handler(context):
            await asyncio.sleep(0.1)
            raise RuntimeError("Child task failed")
        
        child1 = TaskNode(child1_config, handler=success_handler)
        child2 = TaskNode(child2_config, handler=fail_handler)
        
        # 创建快速失败的并行节点
        parallel_config = NodeConfig(
            id="parallel_fail_fast",
            name="快速失败并行",
            type=NodeType.PARALLEL,
            parameters={"fail_fast": True}
        )
        
        parallel_node = ParallelNode(parallel_config, child_nodes=[child1, child2])
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行应该因快速失败而抛出异常
        with pytest.raises(NodeExecutionError, match="并行执行失败"):
            await parallel_node.execute(workflow_state)
    
    @pytest.mark.asyncio
    async def test_parallel_node_fault_tolerant(self):
        """测试容错模式的并行执行"""
        # 创建子任务节点，其中一个会失败
        child1_config = NodeConfig(id="child1", name="子任务1", type=NodeType.TASK)
        child2_config = NodeConfig(id="child2", name="子任务2", type=NodeType.TASK)
        
        async def success_handler(context):
            return {"result": "success"}
        
        async def fail_handler(context):
            raise RuntimeError("Child task failed")
        
        child1 = TaskNode(child1_config, handler=success_handler)
        child2 = TaskNode(child2_config, handler=fail_handler)
        
        # 创建容错的并行节点
        parallel_config = NodeConfig(
            id="parallel_tolerant",
            name="容错并行",
            type=NodeType.PARALLEL,
            parameters={"fail_fast": False}
        )
        
        parallel_node = ParallelNode(parallel_config, child_nodes=[child1, child2])
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行并行节点
        result = await parallel_node.execute(workflow_state)
        
        # 验证结果：一个成功，一个失败
        assert result["success_count"] == 1
        assert result["failed_count"] == 1
        assert result["results"]["child1"]["result"] == "success"
        assert "error" in result["results"]["child2"]


class TestLoopNode:
    """循环节点测试类"""
    
    @pytest.mark.asyncio
    async def test_loop_node_count_based(self):
        """测试基于次数的循环"""
        # 创建循环体任务
        body_config = NodeConfig(id="loop_body", name="循环体", type=NodeType.TASK)
        
        iteration_results = []
        
        async def body_handler(context):
            iteration = context.get("iteration", 0)
            iteration_results.append(iteration)
            return {"iteration": iteration, "result": f"iteration_{iteration}"}
        
        body_node = TaskNode(body_config, handler=body_handler)
        
        # 创建循环节点
        loop_config = NodeConfig(
            id="count_loop",
            name="计数循环",
            type=NodeType.LOOP,
            parameters={
                "loop_type": "count",
                "count": 3
            }
        )
        
        loop_node = LoopNode(loop_config, body_node=body_node)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行循环节点
        result = await loop_node.execute(workflow_state)
        
        # 验证结果
        assert result["iterations"] == 3
        assert len(result["results"]) == 3
        assert iteration_results == [0, 1, 2]
    
    @pytest.mark.asyncio
    async def test_loop_node_condition_based(self):
        """测试基于条件的循环"""
        # 创建循环体任务
        body_config = NodeConfig(id="loop_body", name="循环体", type=NodeType.TASK)
        
        counter = 0
        
        async def body_handler(context):
            nonlocal counter
            counter += 1
            return {"counter": counter}
        
        body_node = TaskNode(body_config, handler=body_handler)
        
        # 创建条件循环节点
        loop_config = NodeConfig(
            id="condition_loop",
            name="条件循环",
            type=NodeType.LOOP,
            parameters={
                "loop_type": "condition",
                "condition": "len(results) < 3",  # 当结果少于3个时继续循环
                "max_iterations": 10  # 设置最大迭代次数防止无限循环
            }
        )
        
        loop_node = LoopNode(loop_config, body_node=body_node)
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        
        # 执行循环节点
        result = await loop_node.execute(workflow_state)
        
        # 验证结果
        assert result["iterations"] == 3
        assert len(result["results"]) == 3


class TestMergeNode:
    """合并节点测试类"""
    
    @pytest.mark.asyncio
    async def test_merge_node_collect_strategy(self):
        """测试收集合并策略"""
        config = NodeConfig(
            id="merge1",
            name="合并节点",
            type=NodeType.MERGE,
            depends_on=["task1", "task2"],
            parameters={"merge_strategy": "collect"}
        )
        
        merge_node = MergeNode(config)
        
        # 创建包含依赖节点结果的工作流状态
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        workflow_state.nodes["task1"] = NodeState(
            node_id="task1",
            status=NodeStatus.COMPLETED,
            output_data={"result": "result1", "value": 10}
        )
        workflow_state.nodes["task2"] = NodeState(
            node_id="task2",
            status=NodeStatus.COMPLETED,
            output_data={"result": "result2", "value": 20}
        )
        
        # 执行合并节点
        result = await merge_node.execute(workflow_state)
        
        # 验证结果
        assert result["count"] == 2
        assert "task1" in result["inputs"]
        assert "task2" in result["inputs"]
        assert result["inputs"]["task1"]["result"] == "result1"
        assert result["inputs"]["task2"]["result"] == "result2"
    
    @pytest.mark.asyncio
    async def test_merge_node_merge_strategy(self):
        """测试合并策略"""
        config = NodeConfig(
            id="merge2",
            name="合并节点",
            type=NodeType.MERGE,
            depends_on=["task1", "task2"],
            parameters={"merge_strategy": "merge"}
        )
        
        merge_node = MergeNode(config)
        
        # 创建包含依赖节点结果的工作流状态
        workflow_state = WorkflowState(workflow_id="test", execution_id="exec1")
        workflow_state.nodes["task1"] = NodeState(
            node_id="task1",
            status=NodeStatus.COMPLETED,
            output_data={"key1": "value1", "common": "from_task1"}
        )
        workflow_state.nodes["task2"] = NodeState(
            node_id="task2",
            status=NodeStatus.COMPLETED,
            output_data={"key2": "value2", "common": "from_task2"}
        )
        
        # 执行合并节点
        result = await merge_node.execute(workflow_state)
        
        # 验证结果：字典应该被合并
        assert result["key1"] == "value1"
        assert result["key2"] == "value2"
        assert result["common"] == "from_task2"  # 后面的值覆盖前面的


class TestNodeFactory:
    """节点工厂测试类"""
    
    def test_create_task_node(self):
        """测试创建任务节点"""
        config = NodeConfig(
            id="test_task",
            name="测试任务",
            type=NodeType.TASK
        )
        
        node = create_node(config)
        assert isinstance(node, TaskNode)
        assert node.node_id == "test_task"
    
    def test_create_condition_node(self):
        """测试创建条件节点"""
        config = NodeConfig(
            id="test_condition",
            name="测试条件",
            type=NodeType.CONDITION
        )
        
        node = create_node(config)
        assert isinstance(node, ConditionNode)
        assert node.node_id == "test_condition"
    
    def test_create_parallel_node(self):
        """测试创建并行节点"""
        config = NodeConfig(
            id="test_parallel",
            name="测试并行",
            type=NodeType.PARALLEL
        )
        
        node = create_node(config)
        assert isinstance(node, ParallelNode)
        assert node.node_id == "test_parallel"
    
    def test_create_loop_node(self):
        """测试创建循环节点"""
        config = NodeConfig(
            id="test_loop",
            name="测试循环",
            type=NodeType.LOOP
        )
        
        node = create_node(config)
        assert isinstance(node, LoopNode)
        assert node.node_id == "test_loop"
    
    def test_create_merge_node(self):
        """测试创建合并节点"""
        config = NodeConfig(
            id="test_merge",
            name="测试合并",
            type=NodeType.MERGE
        )
        
        node = create_node(config)
        assert isinstance(node, MergeNode)
        assert node.node_id == "test_merge"
    
    def test_create_start_end_nodes(self):
        """测试创建开始和结束节点"""
        start_config = NodeConfig(
            id="start",
            name="开始",
            type=NodeType.START
        )
        
        end_config = NodeConfig(
            id="end",
            name="结束",
            type=NodeType.END
        )
        
        start_node = create_node(start_config)
        end_node = create_node(end_config)
        
        # START和END节点使用TaskNode实现
        assert isinstance(start_node, TaskNode)
        assert isinstance(end_node, TaskNode)
        assert start_node.node_type == NodeType.START
        assert end_node.node_type == NodeType.END