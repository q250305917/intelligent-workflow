# -*- coding: utf-8 -*-
"""
调度系统数据模型

定义调度任务、作业状态和配置的数据结构
"""

from enum import Enum
from typing import Optional, Dict, Any, List, Union
from datetime import datetime
from pydantic import BaseModel, Field, field_validator, model_validator
import uuid


class ScheduleType(str, Enum):
    """调度类型枚举"""
    CRON = "cron"           # Cron表达式调度
    INTERVAL = "interval"   # 间隔调度
    DATE = "date"          # 单次定时调度
    IMMEDIATE = "immediate" # 立即执行


class JobStatus(str, Enum):
    """任务执行状态"""
    PENDING = "pending"         # 等待执行
    RUNNING = "running"         # 正在执行
    COMPLETED = "completed"     # 执行完成
    FAILED = "failed"          # 执行失败
    CANCELLED = "cancelled"     # 已取消
    PAUSED = "paused"          # 已暂停
    RETRYING = "retrying"      # 重试中


class ScheduleConfig(BaseModel):
    """调度配置模型"""
    
    # 基础配置
    schedule_type: ScheduleType = Field(..., description="调度类型")
    
    # Cron调度配置
    cron_expression: Optional[str] = Field(None, description="Cron表达式")
    
    # 间隔调度配置  
    interval_seconds: Optional[int] = Field(None, description="间隔秒数")
    interval_minutes: Optional[int] = Field(None, description="间隔分钟数")
    interval_hours: Optional[int] = Field(None, description="间隔小时数")
    interval_days: Optional[int] = Field(None, description="间隔天数")
    
    # 日期调度配置
    run_date: Optional[datetime] = Field(None, description="执行时间")
    
    # 通用配置
    timezone: str = Field(default="Asia/Shanghai", description="时区")
    jitter: Optional[int] = Field(None, description="随机延迟秒数")
    misfire_grace_time: Optional[int] = Field(30, description="错过执行的宽限时间")
    
    # 重试配置
    max_instances: int = Field(default=1, description="最大并发实例数")
    coalesce: bool = Field(default=True, description="是否合并多个pending的job")
    
    @model_validator(mode='after')
    def validate_schedule_config(self):
        """验证调度配置"""
        # 验证Cron表达式
        if self.schedule_type == ScheduleType.CRON and not self.cron_expression:
            raise ValueError("Cron调度必须提供cron_expression")
        
        # 验证执行日期
        if self.schedule_type == ScheduleType.DATE and not self.run_date:
            raise ValueError("日期调度必须提供run_date")
        
        # 验证间隔配置
        if self.schedule_type == ScheduleType.INTERVAL:
            interval_fields = [
                self.interval_seconds, self.interval_minutes, 
                self.interval_hours, self.interval_days
            ]
            if not any(interval_fields):
                raise ValueError("间隔调度必须提供至少一个间隔参数")
        
        return self


class ScheduleJob(BaseModel):
    """调度任务模型"""
    
    # 基础信息
    id: str = Field(default_factory=lambda: str(uuid.uuid4()), description="任务ID")
    name: str = Field(..., description="任务名称")
    description: Optional[str] = Field(None, description="任务描述")
    
    # 工作流信息
    workflow_id: str = Field(..., description="工作流ID")
    workflow_input: Dict[str, Any] = Field(default_factory=dict, description="工作流输入数据")
    
    # 调度配置
    schedule_config: ScheduleConfig = Field(..., description="调度配置")
    
    # 任务状态
    status: JobStatus = Field(default=JobStatus.PENDING, description="任务状态")
    
    # 执行信息
    execution_count: int = Field(default=0, description="执行次数")
    last_execution_time: Optional[datetime] = Field(None, description="上次执行时间")
    next_execution_time: Optional[datetime] = Field(None, description="下次执行时间")
    
    # 重试配置
    max_retries: int = Field(default=3, description="最大重试次数")
    retry_count: int = Field(default=0, description="当前重试次数") 
    retry_delay: int = Field(default=60, description="重试延迟秒数")
    
    # 元数据
    created_at: datetime = Field(default_factory=datetime.utcnow, description="创建时间")
    updated_at: datetime = Field(default_factory=datetime.utcnow, description="更新时间")
    created_by: Optional[str] = Field(None, description="创建者")
    
    # 执行历史（最近的几次执行记录）
    recent_executions: List[Dict[str, Any]] = Field(default_factory=list, description="最近执行记录")
    
    # 监控配置
    enable_monitoring: bool = Field(default=True, description="是否启用监控")
    alert_on_failure: bool = Field(default=False, description="失败时是否告警")
    
    class Config:
        """Pydantic配置"""
        json_encoders = {
            datetime: lambda v: v.isoformat() if v else None
        }
    
    def add_execution_record(self, execution_id: str, status: str, 
                           start_time: datetime, end_time: Optional[datetime] = None,
                           error_message: Optional[str] = None):
        """添加执行记录"""
        record = {
            'execution_id': execution_id,
            'status': status,
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat() if end_time else None,
            'error_message': error_message,
            'duration_seconds': (end_time - start_time).total_seconds() if end_time else None
        }
        
        # 保持最近10条记录
        self.recent_executions.insert(0, record)
        if len(self.recent_executions) > 10:
            self.recent_executions = self.recent_executions[:10]
        
        self.updated_at = datetime.utcnow()
    
    def update_status(self, status: JobStatus):
        """更新任务状态"""
        self.status = status
        self.updated_at = datetime.utcnow()
    
    def increment_execution_count(self):
        """增加执行计数"""
        self.execution_count += 1
        self.last_execution_time = datetime.utcnow()
        self.updated_at = datetime.utcnow()
    
    def increment_retry_count(self):
        """增加重试计数"""
        self.retry_count += 1
        self.updated_at = datetime.utcnow()
    
    def reset_retry_count(self):
        """重置重试计数"""
        self.retry_count = 0
        self.updated_at = datetime.utcnow()
    
    def can_retry(self) -> bool:
        """判断是否可以重试"""
        return self.retry_count < self.max_retries
    
    def is_active(self) -> bool:
        """判断任务是否处于活跃状态"""
        return self.status not in [JobStatus.COMPLETED, JobStatus.CANCELLED, JobStatus.FAILED]
    
    def get_execution_summary(self) -> Dict[str, Any]:
        """获取执行摘要信息"""
        success_count = sum(1 for exec in self.recent_executions if exec['status'] == 'completed')
        failed_count = sum(1 for exec in self.recent_executions if exec['status'] == 'failed')
        
        avg_duration = None
        if self.recent_executions:
            durations = [exec['duration_seconds'] for exec in self.recent_executions 
                        if exec['duration_seconds'] is not None]
            if durations:
                avg_duration = sum(durations) / len(durations)
        
        return {
            'total_executions': self.execution_count,
            'recent_success_count': success_count,
            'recent_failed_count': failed_count,
            'success_rate': success_count / len(self.recent_executions) if self.recent_executions else 0,
            'average_duration_seconds': avg_duration,
            'current_retry_count': self.retry_count,
            'max_retries': self.max_retries,
            'last_execution_time': self.last_execution_time,
            'next_execution_time': self.next_execution_time
        }


class JobExecutionResult(BaseModel):
    """任务执行结果模型"""
    
    job_id: str = Field(..., description="任务ID")
    execution_id: str = Field(..., description="执行ID")  
    workflow_execution_id: Optional[str] = Field(None, description="工作流执行ID")
    
    status: JobStatus = Field(..., description="执行状态")
    start_time: datetime = Field(..., description="开始时间")
    end_time: Optional[datetime] = Field(None, description="结束时间")
    
    result_data: Optional[Dict[str, Any]] = Field(None, description="执行结果数据")
    error_message: Optional[str] = Field(None, description="错误信息")
    error_traceback: Optional[str] = Field(None, description="错误堆栈")
    
    execution_logs: List[str] = Field(default_factory=list, description="执行日志")
    
    @property
    def duration_seconds(self) -> Optional[float]:
        """计算执行时长（秒）"""
        if self.start_time and self.end_time:
            return (self.end_time - self.start_time).total_seconds()
        return None
    
    @property
    def is_successful(self) -> bool:
        """判断是否执行成功"""
        return self.status == JobStatus.COMPLETED
    
    @property 
    def is_failed(self) -> bool:
        """判断是否执行失败"""
        return self.status == JobStatus.FAILED