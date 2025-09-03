# -*- coding: utf-8 -*-
"""
调度系统集成管理器

提供调度系统与工作流引擎的深度集成：
- 统一的调度管理接口
- 服务生命周期管理
- 配置整合和初始化
- 健康检查和监控
"""

import asyncio
import logging
from typing import Optional, Dict, Any
from contextlib import asynccontextmanager

from ..workflow.engine import WorkflowEngine
from .scheduler import WorkflowScheduler
from .monitor import SchedulerMonitor
from .models import ScheduleJob, ScheduleType, ScheduleConfig, JobStatus
from ...config import Settings

logger = logging.getLogger(__name__)


class SchedulerIntegrationError(Exception):
    """调度系统集成错误"""
    pass


class SchedulerManager:
    """
    调度系统集成管理器
    
    负责调度系统组件的统一管理和协调：
    - 初始化和配置所有调度组件
    - 管理服务启动和关闭流程
    - 提供统一的调度管理接口
    - 处理组件间的协调和通信
    """
    
    def __init__(self, settings: Settings, workflow_engine: WorkflowEngine):
        """初始化调度管理器
        
        Args:
            settings: 应用配置
            workflow_engine: 工作流引擎实例
        """
        self.settings = settings
        self.workflow_engine = workflow_engine
        
        # 调度器组件
        self.scheduler: Optional[WorkflowScheduler] = None
        self.monitor: Optional[SchedulerMonitor] = None
        
        # 运行状态
        self._is_initialized = False
        self._is_running = False
        
        # 自动清理任务
        self._cleanup_task: Optional[asyncio.Task] = None
        
        logger.info("调度系统集成管理器初始化")
    
    async def initialize(self):
        """初始化调度系统组件"""
        if self._is_initialized:
            logger.warning("调度系统已初始化")
            return
        
        try:
            logger.info("开始初始化调度系统组件...")
            
            # 创建调度器
            self.scheduler = WorkflowScheduler(
                workflow_engine=self.workflow_engine,
                redis_url=self.settings.scheduler.REDIS_URL,
                max_workers=self.settings.scheduler.MAX_WORKERS,
                timezone=self.settings.scheduler.TIMEZONE
            )
            
            # 创建监控器
            if self.settings.scheduler.ENABLE_MONITORING:
                self.monitor = SchedulerMonitor(
                    task_queue=self.scheduler.task_queue,
                    metric_retention_hours=self.settings.scheduler.METRIC_RETENTION_HOURS,
                    alert_check_interval=self.settings.scheduler.ALERT_CHECK_INTERVAL
                )
                
                # 设置监控回调
                self._setup_monitoring_integration()
            
            self._is_initialized = True
            logger.info("调度系统组件初始化完成")
            
        except Exception as e:
            logger.error(f"调度系统初始化失败: {e}")
            raise SchedulerIntegrationError(f"调度系统初始化失败: {e}") from e
    
    async def start(self):
        """启动调度系统"""
        if not self._is_initialized:
            await self.initialize()
        
        if self._is_running:
            logger.warning("调度系统已在运行")
            return
        
        try:
            logger.info("启动调度系统...")
            
            # 启动调度器
            if self.scheduler:
                await self.scheduler.start()
            
            # 启动监控器
            if self.monitor:
                await self.monitor.start()
            
            # 启动自动清理任务
            if self.settings.scheduler.AUTO_CLEANUP_ENABLED:
                await self._start_auto_cleanup()
            
            self._is_running = True
            logger.info("调度系统启动成功")
            
        except Exception as e:
            logger.error(f"调度系统启动失败: {e}")
            await self.shutdown()  # 清理已启动的组件
            raise SchedulerIntegrationError(f"调度系统启动失败: {e}") from e
    
    async def shutdown(self):
        """关闭调度系统"""
        if not self._is_running:
            return
        
        try:
            logger.info("关闭调度系统...")
            
            # 停止自动清理任务
            if self._cleanup_task:
                self._cleanup_task.cancel()
                try:
                    await self._cleanup_task
                except asyncio.CancelledError:
                    pass
                self._cleanup_task = None
            
            # 关闭监控器
            if self.monitor:
                await self.monitor.stop()
            
            # 关闭调度器
            if self.scheduler:
                await self.scheduler.shutdown()
            
            self._is_running = False
            logger.info("调度系统已关闭")
            
        except Exception as e:
            logger.error(f"关闭调度系统失败: {e}")
    
    def _setup_monitoring_integration(self):
        """设置监控集成"""
        if not self.monitor or not self.scheduler:
            return
        
        # 添加调度器事件监听器
        self.scheduler.add_event_listener('job_completed', self._on_job_completed)
        self.scheduler.add_event_listener('job_failed', self._on_job_failed)
        self.scheduler.add_event_listener('job_scheduled', self._on_job_scheduled)
        
        # 添加监控告警回调
        self.monitor.add_alert_callback(self._on_alert_triggered)
        
        logger.info("监控集成设置完成")
    
    async def _on_job_completed(self, event_data: Dict[str, Any]):
        """任务完成事件处理"""
        logger.debug(f"任务完成事件: {event_data}")
        # 这里可以添加额外的处理逻辑，如发送通知等
    
    async def _on_job_failed(self, event_data: Dict[str, Any]):
        """任务失败事件处理"""
        logger.warning(f"任务失败事件: {event_data}")
        # 这里可以添加额外的处理逻辑，如发送告警等
    
    async def _on_job_scheduled(self, event_data: Dict[str, Any]):
        """任务调度事件处理"""
        logger.debug(f"任务调度事件: {event_data}")
    
    async def _on_alert_triggered(self, alert):
        """告警触发处理"""
        logger.warning(f"系统告警: {alert.title} - {alert.message}")
        # 这里可以集成告警通知系统
    
    async def _start_auto_cleanup(self):
        """启动自动清理任务"""
        if self._cleanup_task:
            return
        
        self._cleanup_task = asyncio.create_task(self._auto_cleanup_loop())
        logger.info("自动清理任务已启动")
    
    async def _auto_cleanup_loop(self):
        """自动清理循环"""
        try:
            while True:
                try:
                    # 每24小时执行一次清理
                    await asyncio.sleep(24 * 3600)
                    
                    if self.scheduler and self.scheduler.task_queue:
                        # 清理已完成的任务
                        keep_days = self.settings.scheduler.CLEANUP_COMPLETED_TASKS_DAYS
                        cleaned_count = await self.scheduler.task_queue.cleanup_completed_tasks(keep_days)
                        
                        logger.info(f"自动清理完成: 清理了{cleaned_count}个已完成任务")
                    
                except Exception as e:
                    logger.error(f"自动清理失败: {e}")
                    
        except asyncio.CancelledError:
            logger.info("自动清理任务被取消")
        except Exception as e:
            logger.error(f"自动清理循环异常: {e}")
    
    # 对外接口方法
    async def add_schedule_job(self, job: ScheduleJob) -> str:
        """添加调度任务
        
        Args:
            job: 调度任务
            
        Returns:
            str: 任务ID
        """
        if not self.scheduler:
            raise SchedulerIntegrationError("调度器未初始化")
        
        return await self.scheduler.add_job(job)
    
    async def remove_schedule_job(self, job_id: str) -> bool:
        """移除调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功移除
        """
        if not self.scheduler:
            raise SchedulerIntegrationError("调度器未初始化")
        
        return await self.scheduler.remove_job(job_id)
    
    async def pause_schedule_job(self, job_id: str) -> bool:
        """暂停调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功暂停
        """
        if not self.scheduler:
            raise SchedulerIntegrationError("调度器未初始化")
        
        return await self.scheduler.pause_job(job_id)
    
    async def resume_schedule_job(self, job_id: str) -> bool:
        """恢复调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功恢复
        """
        if not self.scheduler:
            raise SchedulerIntegrationError("调度器未初始化")
        
        return await self.scheduler.resume_job(job_id)
    
    async def trigger_schedule_job(self, job_id: str) -> bool:
        """立即触发任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功触发
        """
        if not self.scheduler:
            raise SchedulerIntegrationError("调度器未初始化")
        
        return await self.scheduler.trigger_job(job_id)
    
    def get_schedule_job(self, job_id: str) -> Optional[ScheduleJob]:
        """获取调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            ScheduleJob: 调度任务
        """
        if not self.scheduler:
            return None
        
        return self.scheduler.get_job(job_id)
    
    def list_schedule_jobs(self, status_filter: Optional[JobStatus] = None):
        """列出调度任务
        
        Args:
            status_filter: 状态过滤器
            
        Returns:
            List[ScheduleJob]: 任务列表
        """
        if not self.scheduler:
            return []
        
        return self.scheduler.list_jobs(status_filter)
    
    async def get_scheduler_stats(self) -> Dict[str, Any]:
        """获取调度器统计信息
        
        Returns:
            Dict: 统计信息
        """
        if not self.scheduler:
            return {'error': '调度器未初始化'}
        
        return await self.scheduler.get_scheduler_stats()
    
    async def get_system_health(self) -> Dict[str, Any]:
        """获取系统健康状态
        
        Returns:
            Dict: 健康状态
        """
        try:
            health = {
                'scheduler': None,
                'monitor': None,
                'integration': {
                    'initialized': self._is_initialized,
                    'running': self._is_running
                }
            }
            
            # 调度器健康检查
            if self.scheduler:
                health['scheduler'] = await self.scheduler.health_check()
            
            # 监控器健康检查
            if self.monitor:
                health['monitor'] = await self.monitor.get_system_health()
            
            # 整体状态评估
            overall_status = 'healthy'
            if not self._is_running:
                overall_status = 'down'
            elif health['scheduler'] and health['scheduler'].get('overall_status') != 'healthy':
                overall_status = health['scheduler']['overall_status']
            elif health['monitor'] and health['monitor'].get('overall_status') != 'healthy':
                overall_status = health['monitor']['overall_status']
            
            health['overall_status'] = overall_status
            
            return health
            
        except Exception as e:
            logger.error(f"获取系统健康状态失败: {e}")
            return {
                'overall_status': 'error',
                'error': str(e)
            }
    
    async def generate_monitoring_report(self, hours: int = 24) -> Dict[str, Any]:
        """生成监控报告
        
        Args:
            hours: 报告时间范围
            
        Returns:
            Dict: 监控报告
        """
        if not self.monitor:
            return {'error': '监控器未启用'}
        
        return await self.monitor.generate_report(hours)
    
    @property
    def is_running(self) -> bool:
        """检查是否运行中"""
        return self._is_running
    
    @property
    def is_initialized(self) -> bool:
        """检查是否已初始化"""
        return self._is_initialized


# 全局调度管理器实例（在应用启动时初始化）
_scheduler_manager: Optional[SchedulerManager] = None


def get_scheduler_manager() -> Optional[SchedulerManager]:
    """获取全局调度管理器实例"""
    return _scheduler_manager


def set_scheduler_manager(manager: SchedulerManager):
    """设置全局调度管理器实例"""
    global _scheduler_manager
    _scheduler_manager = manager


@asynccontextmanager
async def scheduler_lifespan(settings: Settings, workflow_engine: WorkflowEngine):
    """调度系统生命周期管理器（上下文管理器）
    
    Args:
        settings: 应用配置
        workflow_engine: 工作流引擎
    """
    manager = SchedulerManager(settings, workflow_engine)
    set_scheduler_manager(manager)
    
    try:
        # 启动调度系统
        await manager.start()
        yield manager
    finally:
        # 关闭调度系统
        await manager.shutdown()
        set_scheduler_manager(None)