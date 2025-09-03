# -*- coding: utf-8 -*-
"""
调度系统集成测试
"""

import pytest
import asyncio
from datetime import datetime
from unittest.mock import AsyncMock, Mock

from app.config import Settings
from app.core.workflow.engine import WorkflowEngine
from app.core.scheduler.integration import SchedulerManager
from app.core.scheduler.models import ScheduleJob, ScheduleType, ScheduleConfig, JobStatus


@pytest.fixture
def mock_settings():
    """模拟配置"""
    settings = Mock(spec=Settings)
    settings.scheduler = Mock()
    settings.scheduler.REDIS_URL = "redis://localhost:6379/1"  # 使用测试数据库
    settings.scheduler.MAX_WORKERS = 2
    settings.scheduler.TIMEZONE = "Asia/Shanghai"
    settings.scheduler.ENABLE_MONITORING = True
    settings.scheduler.METRIC_RETENTION_HOURS = 1
    settings.scheduler.ALERT_CHECK_INTERVAL = 10
    settings.scheduler.AUTO_CLEANUP_ENABLED = False  # 测试中禁用自动清理
    settings.scheduler.CLEANUP_COMPLETED_TASKS_DAYS = 1
    return settings


@pytest.fixture
def mock_workflow_engine():
    """模拟工作流引擎"""
    engine = Mock(spec=WorkflowEngine)
    engine.list_workflows.return_value = ["test_workflow"]
    engine.execute_workflow = AsyncMock(return_value="exec_123")
    engine.get_workflow_status = Mock()
    
    # 模拟成功执行的工作流状态
    mock_state = Mock()
    mock_state.status.value = "completed"
    mock_state.dict.return_value = {"status": "completed"}
    engine.get_workflow_status.return_value = mock_state
    
    return engine


class TestSchedulerManager:
    """测试调度管理器"""
    
    @pytest.mark.asyncio
    async def test_initialization(self, mock_settings, mock_workflow_engine):
        """测试初始化"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        
        assert not manager.is_initialized
        assert not manager.is_running
        assert manager.scheduler is None
        assert manager.monitor is None
    
    @pytest.mark.asyncio
    async def test_initialize_components(self, mock_settings, mock_workflow_engine):
        """测试组件初始化"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        
        await manager.initialize()
        
        assert manager.is_initialized
        assert manager.scheduler is not None
        assert manager.monitor is not None
    
    @pytest.mark.asyncio
    async def test_start_and_shutdown(self, mock_settings, mock_workflow_engine):
        """测试启动和关闭"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        
        # 启动
        await manager.start()
        assert manager.is_running
        assert manager.is_initialized
        
        # 关闭
        await manager.shutdown()
        assert not manager.is_running
    
    @pytest.mark.asyncio
    async def test_add_schedule_job(self, mock_settings, mock_workflow_engine):
        """测试添加调度任务"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            # 创建测试任务
            config = ScheduleConfig(
                schedule_type=ScheduleType.IMMEDIATE
            )
            job = ScheduleJob(
                name="测试任务",
                workflow_id="test_workflow",
                schedule_config=config
            )
            
            # 添加任务
            job_id = await manager.add_schedule_job(job)
            
            assert job_id == job.id
            
            # 验证任务已添加
            added_job = manager.get_schedule_job(job_id)
            assert added_job is not None
            assert added_job.name == "测试任务"
            
        finally:
            await manager.shutdown()
    
    @pytest.mark.asyncio
    async def test_job_lifecycle(self, mock_settings, mock_workflow_engine):
        """测试任务生命周期管理"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            # 创建任务
            config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
            job = ScheduleJob(
                name="生命周期测试",
                workflow_id="test_workflow",
                schedule_config=config
            )
            
            job_id = await manager.add_schedule_job(job)
            
            # 暂停任务
            result = await manager.pause_schedule_job(job_id)
            assert result is True
            
            # 恢复任务
            result = await manager.resume_schedule_job(job_id)
            assert result is True
            
            # 移除任务
            result = await manager.remove_schedule_job(job_id)
            assert result is True
            
            # 验证任务已移除
            removed_job = manager.get_schedule_job(job_id)
            assert removed_job is None or removed_job.status == JobStatus.CANCELLED
            
        finally:
            await manager.shutdown()
    
    @pytest.mark.asyncio
    async def test_list_schedule_jobs(self, mock_settings, mock_workflow_engine):
        """测试列出调度任务"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            # 添加多个任务
            jobs_to_add = []
            for i in range(3):
                config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
                job = ScheduleJob(
                    name=f"测试任务{i}",
                    workflow_id="test_workflow",
                    schedule_config=config
                )
                jobs_to_add.append(job)
                await manager.add_schedule_job(job)
            
            # 列出所有任务
            all_jobs = manager.list_schedule_jobs()
            assert len(all_jobs) >= 3
            
            # 按状态过滤
            pending_jobs = manager.list_schedule_jobs(status_filter=JobStatus.PENDING)
            assert len(pending_jobs) >= 3
            
        finally:
            await manager.shutdown()
    
    @pytest.mark.asyncio
    async def test_get_scheduler_stats(self, mock_settings, mock_workflow_engine):
        """测试获取调度器统计"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            stats = await manager.get_scheduler_stats()
            
            assert 'scheduler' in stats
            assert 'queue' in stats
            assert 'system' in stats
            assert 'timestamp' in stats
            
        finally:
            await manager.shutdown()
    
    @pytest.mark.asyncio
    async def test_system_health_check(self, mock_settings, mock_workflow_engine):
        """测试系统健康检查"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            health = await manager.get_system_health()
            
            assert 'scheduler' in health
            assert 'monitor' in health
            assert 'integration' in health
            assert 'overall_status' in health
            
            integration = health['integration']
            assert integration['initialized'] is True
            assert integration['running'] is True
            
        finally:
            await manager.shutdown()
    
    @pytest.mark.asyncio
    async def test_error_handling_uninitialized_scheduler(self, mock_settings, mock_workflow_engine):
        """测试未初始化调度器的错误处理"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        
        # 不初始化就尝试添加任务应该抛出异常
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="错误测试", workflow_id="test", schedule_config=config)
        
        with pytest.raises(Exception):  # 应该抛出SchedulerIntegrationError
            await manager.add_schedule_job(job)
    
    @pytest.mark.asyncio
    async def test_monitoring_integration(self, mock_settings, mock_workflow_engine):
        """测试监控集成"""
        manager = SchedulerManager(mock_settings, mock_workflow_engine)
        await manager.start()
        
        try:
            # 检查监控器是否已启动
            assert manager.monitor is not None
            
            # 生成监控报告
            report = await manager.generate_monitoring_report(hours=1)
            
            assert 'report_period' in report
            assert 'system_health' in report
            assert 'generated_at' in report
            
        finally:
            await manager.shutdown()


class TestSchedulerLifespan:
    """测试调度系统生命周期"""
    
    @pytest.mark.asyncio
    async def test_lifespan_context_manager(self, mock_settings, mock_workflow_engine):
        """测试生命周期上下文管理器"""
        from app.core.scheduler.integration import scheduler_lifespan, get_scheduler_manager
        
        # 使用上下文管理器
        async with scheduler_lifespan(mock_settings, mock_workflow_engine) as manager:
            # 在上下文中，管理器应该是运行状态
            assert manager.is_running
            
            # 全局实例应该被设置
            global_manager = get_scheduler_manager()
            assert global_manager is manager
            
            # 可以正常使用调度功能
            config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
            job = ScheduleJob(name="上下文测试", workflow_id="test_workflow", schedule_config=config)
            job_id = await manager.add_schedule_job(job)
            assert job_id is not None
        
        # 退出上下文后，管理器应该被关闭
        assert not manager.is_running
        
        # 全局实例应该被清除
        global_manager = get_scheduler_manager()
        assert global_manager is None


if __name__ == "__main__":
    # 简单的测试运行器
    async def run_tests():
        """运行异步测试"""
        import sys
        import os
        
        # 添加项目根目录到路径
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), '../../..'))
        
        # 运行一个简单的测试
        from app.config import Settings
        from unittest.mock import Mock
        
        print("运行调度系统集成测试...")
        
        # 创建模拟对象
        mock_settings = Mock()
        mock_settings.scheduler = Mock()
        mock_settings.scheduler.REDIS_URL = "redis://localhost:6379/1"
        mock_settings.scheduler.MAX_WORKERS = 1
        mock_settings.scheduler.TIMEZONE = "Asia/Shanghai"
        mock_settings.scheduler.ENABLE_MONITORING = False  # 简化测试
        mock_settings.scheduler.AUTO_CLEANUP_ENABLED = False
        
        mock_engine = Mock()
        mock_engine.list_workflows.return_value = ["test_workflow"]
        
        try:
            # 测试基本初始化
            manager = SchedulerManager(mock_settings, mock_engine)
            await manager.initialize()
            print("✓ 调度管理器初始化成功")
            
            # 测试组件创建
            assert manager.scheduler is not None
            print("✓ 调度器组件创建成功")
            
            print("所有基本测试通过！")
            
        except Exception as e:
            print(f"✗ 测试失败: {e}")
            raise
    
    # 如果直接运行此文件，执行测试
    if __name__ == "__main__":
        asyncio.run(run_tests())