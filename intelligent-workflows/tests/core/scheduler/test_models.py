# -*- coding: utf-8 -*-
"""
调度系统数据模型测试
"""

import pytest
from datetime import datetime
from pydantic import ValidationError

from app.core.scheduler.models import (
    ScheduleType, JobStatus, ScheduleConfig, ScheduleJob, JobExecutionResult
)


class TestScheduleConfig:
    """测试调度配置模型"""
    
    def test_cron_schedule_config(self):
        """测试Cron调度配置"""
        config = ScheduleConfig(
            schedule_type=ScheduleType.CRON,
            cron_expression="0 9 * * 1-5"  # 工作日上午9点
        )
        
        assert config.schedule_type == ScheduleType.CRON
        assert config.cron_expression == "0 9 * * 1-5"
        assert config.timezone == "Asia/Shanghai"  # 默认值
    
    def test_cron_schedule_validation_failure(self):
        """测试Cron调度配置验证失败"""
        with pytest.raises(ValidationError):
            ScheduleConfig(
                schedule_type=ScheduleType.CRON
                # 缺少cron_expression
            )
    
    def test_interval_schedule_config(self):
        """测试间隔调度配置"""
        config = ScheduleConfig(
            schedule_type=ScheduleType.INTERVAL,
            interval_minutes=30
        )
        
        assert config.schedule_type == ScheduleType.INTERVAL
        assert config.interval_minutes == 30
        assert config.interval_seconds is None
    
    def test_date_schedule_config(self):
        """测试日期调度配置"""
        run_date = datetime(2024, 1, 1, 12, 0, 0)
        config = ScheduleConfig(
            schedule_type=ScheduleType.DATE,
            run_date=run_date
        )
        
        assert config.schedule_type == ScheduleType.DATE
        assert config.run_date == run_date
    
    def test_immediate_schedule_config(self):
        """测试立即调度配置"""
        config = ScheduleConfig(
            schedule_type=ScheduleType.IMMEDIATE
        )
        
        assert config.schedule_type == ScheduleType.IMMEDIATE


class TestScheduleJob:
    """测试调度任务模型"""
    
    def test_schedule_job_creation(self):
        """测试调度任务创建"""
        config = ScheduleConfig(
            schedule_type=ScheduleType.CRON,
            cron_expression="0 9 * * *"
        )
        
        job = ScheduleJob(
            name="测试任务",
            workflow_id="test_workflow",
            schedule_config=config,
            description="这是一个测试任务"
        )
        
        assert job.name == "测试任务"
        assert job.workflow_id == "test_workflow"
        assert job.status == JobStatus.PENDING
        assert job.execution_count == 0
        assert job.retry_count == 0
        assert len(job.id) > 0  # 自动生成ID
        assert isinstance(job.created_at, datetime)
    
    def test_job_status_update(self):
        """测试任务状态更新"""
        config = ScheduleConfig(
            schedule_type=ScheduleType.IMMEDIATE
        )
        
        job = ScheduleJob(
            name="状态测试任务",
            workflow_id="test_workflow",
            schedule_config=config
        )
        
        original_updated_at = job.updated_at
        
        # 更新状态
        job.update_status(JobStatus.RUNNING)
        
        assert job.status == JobStatus.RUNNING
        assert job.updated_at > original_updated_at
    
    def test_execution_count_increment(self):
        """测试执行计数增加"""
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="计数测试", workflow_id="test", schedule_config=config)
        
        original_count = job.execution_count
        job.increment_execution_count()
        
        assert job.execution_count == original_count + 1
        assert job.last_execution_time is not None
    
    def test_retry_count_management(self):
        """测试重试计数管理"""
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="重试测试", workflow_id="test", schedule_config=config, max_retries=3)
        
        # 测试can_retry
        assert job.can_retry() is True
        
        # 增加重试计数
        job.increment_retry_count()
        assert job.retry_count == 1
        assert job.can_retry() is True
        
        # 达到最大重试次数
        job.retry_count = 3
        assert job.can_retry() is False
        
        # 重置重试计数
        job.reset_retry_count()
        assert job.retry_count == 0
        assert job.can_retry() is True
    
    def test_execution_record_management(self):
        """测试执行记录管理"""
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="记录测试", workflow_id="test", schedule_config=config)
        
        start_time = datetime.utcnow()
        end_time = datetime.utcnow()
        
        # 添加执行记录
        job.add_execution_record(
            execution_id="exec_1",
            status="completed",
            start_time=start_time,
            end_time=end_time
        )
        
        assert len(job.recent_executions) == 1
        record = job.recent_executions[0]
        assert record['execution_id'] == "exec_1"
        assert record['status'] == "completed"
        assert record['duration_seconds'] is not None
    
    def test_execution_summary(self):
        """测试执行摘要"""
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="摘要测试", workflow_id="test", schedule_config=config)
        
        # 添加一些执行记录
        start_time = datetime.utcnow()
        end_time = datetime.utcnow()
        
        job.add_execution_record("exec_1", "completed", start_time, end_time)
        job.add_execution_record("exec_2", "failed", start_time, end_time, "错误信息")
        job.add_execution_record("exec_3", "completed", start_time, end_time)
        
        summary = job.get_execution_summary()
        
        assert summary['total_executions'] == 0  # execution_count需要手动更新
        assert summary['recent_success_count'] == 2
        assert summary['recent_failed_count'] == 1
        assert summary['success_rate'] == 2/3
    
    def test_job_activity_status(self):
        """测试任务活跃状态"""
        config = ScheduleConfig(schedule_type=ScheduleType.IMMEDIATE)
        job = ScheduleJob(name="活跃测试", workflow_id="test", schedule_config=config)
        
        # 初始状态是活跃的
        assert job.is_active() is True
        
        # 完成状态不活跃
        job.update_status(JobStatus.COMPLETED)
        assert job.is_active() is False
        
        # 取消状态不活跃
        job.update_status(JobStatus.CANCELLED)
        assert job.is_active() is False
        
        # 失败状态不活跃
        job.update_status(JobStatus.FAILED)
        assert job.is_active() is False
        
        # 运行状态是活跃的
        job.update_status(JobStatus.RUNNING)
        assert job.is_active() is True


class TestJobExecutionResult:
    """测试任务执行结果模型"""
    
    def test_execution_result_creation(self):
        """测试执行结果创建"""
        start_time = datetime.utcnow()
        result = JobExecutionResult(
            job_id="test_job",
            execution_id="test_exec",
            status=JobStatus.RUNNING,
            start_time=start_time
        )
        
        assert result.job_id == "test_job"
        assert result.execution_id == "test_exec"
        assert result.status == JobStatus.RUNNING
        assert result.start_time == start_time
        assert result.end_time is None
    
    def test_duration_calculation(self):
        """测试执行时长计算"""
        start_time = datetime(2024, 1, 1, 10, 0, 0)
        end_time = datetime(2024, 1, 1, 10, 5, 30)  # 5分30秒后
        
        result = JobExecutionResult(
            job_id="test_job",
            execution_id="test_exec",
            status=JobStatus.COMPLETED,
            start_time=start_time,
            end_time=end_time
        )
        
        assert result.duration_seconds == 330.0  # 5*60 + 30 = 330秒
    
    def test_success_status_check(self):
        """测试成功状态检查"""
        result = JobExecutionResult(
            job_id="test_job",
            execution_id="test_exec", 
            status=JobStatus.COMPLETED,
            start_time=datetime.utcnow()
        )
        
        assert result.is_successful is True
        assert result.is_failed is False
        
        result.status = JobStatus.FAILED
        assert result.is_successful is False
        assert result.is_failed is True