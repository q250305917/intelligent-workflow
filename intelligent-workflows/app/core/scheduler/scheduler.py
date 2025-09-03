# -*- coding: utf-8 -*-
"""
工作流调度器核心模块

基于APScheduler实现的工作流调度系统，提供：
- Cron表达式和间隔调度
- 任务生命周期管理
- 失败重试机制
- 执行监控和统计
- 与工作流引擎的深度集成
"""

import asyncio
import logging
import uuid
from typing import Dict, List, Optional, Any, Callable
from datetime import datetime, timedelta

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.jobstores.memory import MemoryJobStore
from apscheduler.executors.asyncio import AsyncIOExecutor
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.date import DateTrigger
from apscheduler.events import (
    EVENT_JOB_EXECUTED, EVENT_JOB_ERROR, EVENT_JOB_MISSED,
    EVENT_JOB_SUBMITTED, EVENT_JOB_MAX_INSTANCES
)

from .models import ScheduleJob, ScheduleType, ScheduleConfig, JobStatus, JobExecutionResult
from .queue import TaskQueue, QueueTask, TaskStatus
from ..workflow.engine import WorkflowEngine

logger = logging.getLogger(__name__)


class WorkflowSchedulerError(Exception):
    """工作流调度器错误"""
    pass


class WorkflowScheduler:
    """
    工作流调度器核心类
    
    集成APScheduler和Redis任务队列，提供完整的工作流调度解决方案：
    - 支持多种调度类型（Cron、间隔、日期、立即）
    - 任务队列管理和并发控制
    - 失败重试和错误处理
    - 实时监控和统计
    - 分布式部署支持
    """
    
    def __init__(self, workflow_engine: WorkflowEngine,
                 redis_url: str = "redis://localhost:6379/0",
                 max_workers: int = 10,
                 timezone: str = "Asia/Shanghai"):
        """初始化工作流调度器
        
        Args:
            workflow_engine: 工作流引擎实例
            redis_url: Redis连接URL
            max_workers: 最大工作线程数
            timezone: 时区
        """
        self.workflow_engine = workflow_engine
        self.redis_url = redis_url
        self.max_workers = max_workers
        self.timezone = timezone
        
        # 任务存储
        self._jobs: Dict[str, ScheduleJob] = {}
        
        # 任务队列
        self.task_queue = TaskQueue(redis_url=redis_url)
        
        # APScheduler实例
        self._scheduler = None
        self._setup_scheduler()
        
        # 工作者管理
        self._workers: List[asyncio.Task] = []
        self._worker_stop_event = asyncio.Event()
        
        # 事件监听器
        self._event_listeners: Dict[str, List[Callable]] = {}
        
        # 运行状态
        self._is_running = False
        
        logger.info(f"工作流调度器初始化完成，最大工作者数: {max_workers}")
    
    def _setup_scheduler(self):
        """设置APScheduler调度器"""
        # 配置作业存储
        jobstores = {
            'default': MemoryJobStore()
        }
        
        # 配置执行器
        executors = {
            'default': AsyncIOExecutor()
        }
        
        # 作业默认配置
        job_defaults = {
            'coalesce': True,           # 合并多个pending的job
            'max_instances': 1,         # 每个job最多1个实例同时运行
            'misfire_grace_time': 30    # 错过触发的宽限时间
        }
        
        # 创建调度器
        self._scheduler = AsyncIOScheduler(
            jobstores=jobstores,
            executors=executors,
            job_defaults=job_defaults,
            timezone=self.timezone
        )
        
        # 设置事件监听器
        self._scheduler.add_listener(self._on_job_executed, EVENT_JOB_EXECUTED)
        self._scheduler.add_listener(self._on_job_error, EVENT_JOB_ERROR)
        self._scheduler.add_listener(self._on_job_missed, EVENT_JOB_MISSED)
        self._scheduler.add_listener(self._on_job_submitted, EVENT_JOB_SUBMITTED)
        self._scheduler.add_listener(self._on_job_max_instances, EVENT_JOB_MAX_INSTANCES)
    
    async def start(self):
        """启动调度器"""
        if self._is_running:
            logger.warning("调度器已在运行中")
            return
        
        try:
            # 连接Redis
            await self.task_queue.connect()
            
            # 启动APScheduler
            self._scheduler.start()
            
            # 启动工作者线程
            await self._start_workers()
            
            self._is_running = True
            logger.info("工作流调度器启动成功")
            
        except Exception as e:
            logger.error(f"调度器启动失败: {e}")
            raise WorkflowSchedulerError(f"调度器启动失败: {e}") from e
    
    async def shutdown(self):
        """关闭调度器"""
        if not self._is_running:
            return
        
        try:
            logger.info("正在关闭工作流调度器...")
            
            # 关闭APScheduler
            self._scheduler.shutdown(wait=True)
            
            # 停止工作者
            await self._stop_workers()
            
            # 关闭Redis连接
            await self.task_queue.disconnect()
            
            self._is_running = False
            logger.info("工作流调度器已关闭")
            
        except Exception as e:
            logger.error(f"关闭调度器失败: {e}")
    
    async def add_job(self, job: ScheduleJob) -> str:
        """添加调度任务
        
        Args:
            job: 调度任务配置
            
        Returns:
            str: 任务ID
            
        Raises:
            WorkflowSchedulerError: 添加失败
        """
        try:
            # 验证工作流是否存在
            if job.workflow_id not in self.workflow_engine.list_workflows():
                raise ValueError(f"工作流不存在: {job.workflow_id}")
            
            # 构建APScheduler触发器
            trigger = self._build_trigger(job.schedule_config)
            
            # 添加到APScheduler
            self._scheduler.add_job(
                func=self._schedule_job_execution,
                trigger=trigger,
                args=[job.id],
                id=job.id,
                name=job.name,
                max_instances=job.schedule_config.max_instances,
                coalesce=job.schedule_config.coalesce,
                misfire_grace_time=job.schedule_config.misfire_grace_time
            )
            
            # 存储任务配置
            self._jobs[job.id] = job
            
            # 更新下次执行时间
            scheduler_job = self._scheduler.get_job(job.id)
            if scheduler_job and scheduler_job.next_run_time:
                job.next_execution_time = scheduler_job.next_run_time
            
            logger.info(f"添加调度任务成功: {job.id} ({job.name})")
            
            # 触发事件
            await self._emit_event('job_added', {'job_id': job.id, 'job': job})
            
            return job.id
            
        except Exception as e:
            logger.error(f"添加调度任务失败: {job.id}, 错误: {e}")
            raise WorkflowSchedulerError(f"添加调度任务失败: {e}") from e
    
    async def remove_job(self, job_id: str) -> bool:
        """移除调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功移除
        """
        try:
            # 从APScheduler移除
            if self._scheduler.get_job(job_id):
                self._scheduler.remove_job(job_id)
            
            # 从存储中移除
            if job_id in self._jobs:
                job = self._jobs.pop(job_id)
                job.update_status(JobStatus.CANCELLED)
                
                logger.info(f"移除调度任务: {job_id}")
                
                # 触发事件
                await self._emit_event('job_removed', {'job_id': job_id})
                
                return True
            
            return False
            
        except Exception as e:
            logger.error(f"移除调度任务失败: {job_id}, 错误: {e}")
            return False
    
    async def pause_job(self, job_id: str) -> bool:
        """暂停调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功暂停
        """
        try:
            if job_id not in self._jobs:
                return False
            
            # 暂停APScheduler中的任务
            self._scheduler.pause_job(job_id)
            
            # 更新状态
            self._jobs[job_id].update_status(JobStatus.PAUSED)
            
            logger.info(f"暂停调度任务: {job_id}")
            
            # 触发事件
            await self._emit_event('job_paused', {'job_id': job_id})
            
            return True
            
        except Exception as e:
            logger.error(f"暂停调度任务失败: {job_id}, 错误: {e}")
            return False
    
    async def resume_job(self, job_id: str) -> bool:
        """恢复调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功恢复
        """
        try:
            if job_id not in self._jobs:
                return False
            
            # 恢复APScheduler中的任务
            self._scheduler.resume_job(job_id)
            
            # 更新状态
            self._jobs[job_id].update_status(JobStatus.PENDING)
            
            # 更新下次执行时间
            scheduler_job = self._scheduler.get_job(job_id)
            if scheduler_job and scheduler_job.next_run_time:
                self._jobs[job_id].next_execution_time = scheduler_job.next_run_time
            
            logger.info(f"恢复调度任务: {job_id}")
            
            # 触发事件
            await self._emit_event('job_resumed', {'job_id': job_id})
            
            return True
            
        except Exception as e:
            logger.error(f"恢复调度任务失败: {job_id}, 错误: {e}")
            return False
    
    async def trigger_job(self, job_id: str) -> bool:
        """立即触发任务执行
        
        Args:
            job_id: 任务ID
            
        Returns:
            bool: 是否成功触发
        """
        try:
            if job_id not in self._jobs:
                return False
            
            # 创建立即执行的任务
            await self._schedule_job_execution(job_id)
            
            logger.info(f"立即触发任务执行: {job_id}")
            
            # 触发事件
            await self._emit_event('job_triggered', {'job_id': job_id})
            
            return True
            
        except Exception as e:
            logger.error(f"立即触发任务失败: {job_id}, 错误: {e}")
            return False
    
    def get_job(self, job_id: str) -> Optional[ScheduleJob]:
        """获取调度任务
        
        Args:
            job_id: 任务ID
            
        Returns:
            ScheduleJob: 调度任务，不存在返回None
        """
        return self._jobs.get(job_id)
    
    def list_jobs(self, status_filter: Optional[JobStatus] = None) -> List[ScheduleJob]:
        """列出调度任务
        
        Args:
            status_filter: 状态过滤器
            
        Returns:
            List[ScheduleJob]: 任务列表
        """
        jobs = list(self._jobs.values())
        
        if status_filter:
            jobs = [job for job in jobs if job.status == status_filter]
        
        # 按创建时间倒序排列
        jobs.sort(key=lambda x: x.created_at, reverse=True)
        
        return jobs
    
    async def get_execution_history(self, job_id: str, limit: int = 10) -> List[Dict[str, Any]]:
        """获取任务执行历史
        
        Args:
            job_id: 任务ID
            limit: 返回条数限制
            
        Returns:
            List[Dict]: 执行历史记录
        """
        if job_id not in self._jobs:
            return []
        
        job = self._jobs[job_id]
        return job.recent_executions[:limit]
    
    async def get_scheduler_stats(self) -> Dict[str, Any]:
        """获取调度器统计信息
        
        Returns:
            Dict: 统计信息
        """
        try:
            # 任务统计
            total_jobs = len(self._jobs)
            status_counts = {}
            for job in self._jobs.values():
                status = job.status.value
                status_counts[status] = status_counts.get(status, 0) + 1
            
            # 队列统计
            queue_stats = await self.task_queue.get_queue_stats()
            
            # APScheduler统计
            running_jobs = len([j for j in self._scheduler.get_jobs() if j.next_run_time])
            
            return {
                'scheduler': {
                    'is_running': self._is_running,
                    'total_jobs': total_jobs,
                    'running_jobs': running_jobs,
                    'active_workers': len(self._workers),
                    'status_distribution': status_counts
                },
                'queue': queue_stats,
                'system': {
                    'max_workers': self.max_workers,
                    'timezone': self.timezone,
                    'uptime_seconds': 0  # TODO: 计算运行时间
                },
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"获取调度器统计失败: {e}")
            return {'error': str(e)}
    
    def add_event_listener(self, event_type: str, listener: Callable):
        """添加事件监听器
        
        Args:
            event_type: 事件类型
            listener: 监听器函数
        """
        if event_type not in self._event_listeners:
            self._event_listeners[event_type] = []
        
        self._event_listeners[event_type].append(listener)
        logger.debug(f"添加事件监听器: {event_type}")
    
    def remove_event_listener(self, event_type: str, listener: Callable):
        """移除事件监听器
        
        Args:
            event_type: 事件类型
            listener: 监听器函数
        """
        if event_type in self._event_listeners:
            try:
                self._event_listeners[event_type].remove(listener)
                logger.debug(f"移除事件监听器: {event_type}")
            except ValueError:
                pass
    
    def _build_trigger(self, config: ScheduleConfig):
        """构建APScheduler触发器
        
        Args:
            config: 调度配置
            
        Returns:
            Trigger: APScheduler触发器
        """
        if config.schedule_type == ScheduleType.CRON:
            # Cron触发器
            return CronTrigger.from_crontab(
                config.cron_expression,
                timezone=config.timezone,
                jitter=config.jitter
            )
        
        elif config.schedule_type == ScheduleType.INTERVAL:
            # 间隔触发器
            kwargs = {}
            if config.interval_seconds:
                kwargs['seconds'] = config.interval_seconds
            if config.interval_minutes:
                kwargs['minutes'] = config.interval_minutes
            if config.interval_hours:
                kwargs['hours'] = config.interval_hours
            if config.interval_days:
                kwargs['days'] = config.interval_days
            
            return IntervalTrigger(
                timezone=config.timezone,
                jitter=config.jitter,
                **kwargs
            )
        
        elif config.schedule_type == ScheduleType.DATE:
            # 日期触发器
            return DateTrigger(
                run_date=config.run_date,
                timezone=config.timezone
            )
        
        else:
            raise ValueError(f"不支持的调度类型: {config.schedule_type}")
    
    async def _schedule_job_execution(self, job_id: str):
        """调度任务执行（由APScheduler调用）
        
        Args:
            job_id: 任务ID
        """
        try:
            if job_id not in self._jobs:
                logger.error(f"未找到调度任务: {job_id}")
                return
            
            job = self._jobs[job_id]
            
            # 创建队列任务
            task_id = str(uuid.uuid4())
            queue_task = QueueTask(
                task_id=task_id,
                job_id=job_id,
                workflow_id=job.workflow_id,
                workflow_input=job.workflow_input,
                priority=5,  # 默认优先级
                max_retries=job.max_retries
            )
            
            # 加入任务队列
            success = await self.task_queue.enqueue(queue_task)
            
            if success:
                # 更新任务执行计数
                job.increment_execution_count()
                
                logger.info(f"任务已加入执行队列: {job_id} -> {task_id}")
                
                # 触发事件
                await self._emit_event('job_scheduled', {
                    'job_id': job_id,
                    'task_id': task_id,
                    'workflow_id': job.workflow_id
                })
            else:
                logger.error(f"任务加入队列失败: {job_id}")
            
        except Exception as e:
            logger.error(f"调度任务执行失败: {job_id}, 错误: {e}")
    
    async def _start_workers(self):
        """启动工作者线程"""
        logger.info(f"启动{self.max_workers}个工作者线程")
        
        for i in range(self.max_workers):
            worker_task = asyncio.create_task(
                self._worker_loop(f"worker-{i}")
            )
            self._workers.append(worker_task)
    
    async def _stop_workers(self):
        """停止工作者线程"""
        logger.info("停止工作者线程")
        
        # 设置停止事件
        self._worker_stop_event.set()
        
        # 等待所有工作者完成
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
        
        self._workers.clear()
        self._worker_stop_event.clear()
    
    async def _worker_loop(self, worker_id: str):
        """工作者主循环
        
        Args:
            worker_id: 工作者ID
        """
        logger.info(f"工作者启动: {worker_id}")
        
        try:
            while not self._worker_stop_event.is_set():
                try:
                    # 从队列获取任务
                    task = await self.task_queue.dequeue(worker_id, timeout=5)
                    
                    if task:
                        # 执行任务
                        await self._execute_task(worker_id, task)
                    
                except asyncio.TimeoutError:
                    # 超时正常，继续循环
                    continue
                except Exception as e:
                    logger.error(f"工作者{worker_id}循环错误: {e}")
                    await asyncio.sleep(1)  # 避免错误循环
            
        except Exception as e:
            logger.error(f"工作者{worker_id}异常退出: {e}")
        finally:
            logger.info(f"工作者停止: {worker_id}")
    
    async def _execute_task(self, worker_id: str, task: QueueTask):
        """执行队列任务
        
        Args:
            worker_id: 工作者ID
            task: 队列任务
        """
        start_time = datetime.utcnow()
        execution_id = None
        
        try:
            logger.info(f"工作者{worker_id}开始执行任务: {task.task_id}")
            
            # 获取关联的调度任务
            job = self._jobs.get(task.job_id)
            if not job:
                raise Exception(f"未找到调度任务: {task.job_id}")
            
            # 更新任务状态为运行中
            job.update_status(JobStatus.RUNNING)
            
            # 执行工作流
            execution_id = await self.workflow_engine.execute_workflow(
                task.workflow_id,
                task.workflow_input
            )
            
            # 等待执行完成并获取状态
            workflow_state = self.workflow_engine.get_workflow_status(execution_id)
            
            if workflow_state and workflow_state.status.value == 'completed':
                # 执行成功
                await self.task_queue.complete_task(task.task_id, {
                    'execution_id': execution_id,
                    'workflow_state': workflow_state.dict()
                })
                
                job.update_status(JobStatus.COMPLETED)
                job.reset_retry_count()
                
                # 记录执行历史
                end_time = datetime.utcnow()
                job.add_execution_record(
                    execution_id=execution_id,
                    status='completed',
                    start_time=start_time,
                    end_time=end_time
                )
                
                logger.info(f"任务执行成功: {task.task_id}")
                
                # 触发事件
                await self._emit_event('job_completed', {
                    'job_id': task.job_id,
                    'task_id': task.task_id,
                    'execution_id': execution_id,
                    'duration_seconds': (end_time - start_time).total_seconds()
                })
            
            else:
                # 执行失败
                error_msg = f"工作流执行失败: {workflow_state.error_info if workflow_state else '未知错误'}"
                
                await self._handle_task_failure(task, job, error_msg, start_time, execution_id)
        
        except Exception as e:
            # 任务执行异常
            error_msg = f"任务执行异常: {str(e)}"
            logger.error(f"工作者{worker_id}任务执行失败: {task.task_id}, {error_msg}")
            
            job = self._jobs.get(task.job_id)
            await self._handle_task_failure(task, job, error_msg, start_time, execution_id)
    
    async def _handle_task_failure(self, task: QueueTask, job: Optional[ScheduleJob],
                                 error_msg: str, start_time: datetime, 
                                 execution_id: Optional[str]):
        """处理任务执行失败
        
        Args:
            task: 队列任务
            job: 调度任务
            error_msg: 错误信息
            start_time: 开始时间
            execution_id: 执行ID
        """
        try:
            # 判断是否可以重试
            can_retry = job and job.can_retry() if job else task.retry_count < task.max_retries
            
            # 标记任务失败
            await self.task_queue.fail_task(task.task_id, error_msg, can_retry)
            
            if job:
                if can_retry:
                    job.increment_retry_count()
                    job.update_status(JobStatus.RETRYING)
                    logger.info(f"任务将重试: {task.task_id}, 第{job.retry_count}次")
                else:
                    job.update_status(JobStatus.FAILED)
                    logger.error(f"任务最终失败: {task.task_id}")
                
                # 记录执行历史
                end_time = datetime.utcnow()
                job.add_execution_record(
                    execution_id=execution_id or 'failed_to_start',
                    status='failed',
                    start_time=start_time,
                    end_time=end_time,
                    error_message=error_msg
                )
            
            # 触发事件
            await self._emit_event('job_failed', {
                'job_id': task.job_id,
                'task_id': task.task_id,
                'execution_id': execution_id,
                'error_message': error_msg,
                'can_retry': can_retry,
                'retry_count': job.retry_count if job else task.retry_count
            })
            
        except Exception as e:
            logger.error(f"处理任务失败时出错: {e}")
    
    async def _emit_event(self, event_type: str, event_data: Dict[str, Any]):
        """触发事件
        
        Args:
            event_type: 事件类型
            event_data: 事件数据
        """
        try:
            if event_type in self._event_listeners:
                for listener in self._event_listeners[event_type]:
                    try:
                        if asyncio.iscoroutinefunction(listener):
                            await listener(event_data)
                        else:
                            listener(event_data)
                    except Exception as e:
                        logger.error(f"事件监听器执行失败: {event_type}, {e}")
        except Exception as e:
            logger.error(f"触发事件失败: {event_type}, {e}")
    
    # APScheduler事件处理器
    def _on_job_executed(self, event):
        """任务执行完成事件"""
        logger.debug(f"APScheduler任务执行完成: {event.job_id}")
    
    def _on_job_error(self, event):
        """任务执行错误事件"""
        logger.error(f"APScheduler任务执行错误: {event.job_id}, {event.exception}")
    
    def _on_job_missed(self, event):
        """任务错过触发事件"""
        logger.warning(f"APScheduler任务错过触发: {event.job_id}")
    
    def _on_job_submitted(self, event):
        """任务提交事件"""
        logger.debug(f"APScheduler任务提交: {event.job_id}")
    
    def _on_job_max_instances(self, event):
        """任务达到最大实例数事件"""
        logger.warning(f"APScheduler任务达到最大实例数: {event.job_id}")
    
    # 健康检查方法
    async def health_check(self) -> Dict[str, Any]:
        """健康检查
        
        Returns:
            Dict: 健康状态信息
        """
        try:
            health = {
                'scheduler': {
                    'running': self._is_running and self._scheduler.running,
                    'jobs_count': len(self._jobs)
                },
                'redis': {
                    'connected': False,
                    'queue_size': 0
                },
                'workers': {
                    'active_count': len(self._workers),
                    'max_count': self.max_workers
                },
                'overall_status': 'healthy',
                'timestamp': datetime.utcnow().isoformat()
            }
            
            # 检查Redis连接
            try:
                queue_stats = await self.task_queue.get_queue_stats()
                health['redis']['connected'] = True
                health['redis']['queue_size'] = queue_stats.get('current', {}).get('total', 0)
            except Exception:
                health['redis']['connected'] = False
                health['overall_status'] = 'degraded'
            
            # 检查调度器状态
            if not self._is_running:
                health['overall_status'] = 'down'
            
            return health
            
        except Exception as e:
            logger.error(f"健康检查失败: {e}")
            return {
                'overall_status': 'unhealthy',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }