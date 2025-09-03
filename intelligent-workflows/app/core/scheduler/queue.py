# -*- coding: utf-8 -*-
"""
任务队列管理系统

基于Redis实现的分布式任务队列，提供：
- 任务入队/出队管理
- 优先级队列支持
- 任务状态跟踪
- 队列监控统计
"""

import asyncio
import json
import logging
import redis.asyncio as aioredis
from typing import Dict, List, Optional, Any
from enum import Enum
from datetime import datetime, timedelta
from pydantic import BaseModel, Field

from .models import ScheduleJob, JobStatus

logger = logging.getLogger(__name__)


class TaskStatus(str, Enum):
    """任务在队列中的状态"""
    QUEUED = "queued"           # 已入队
    PROCESSING = "processing"   # 处理中
    COMPLETED = "completed"     # 已完成  
    FAILED = "failed"          # 失败
    TIMEOUT = "timeout"        # 超时
    CANCELLED = "cancelled"    # 已取消


class QueueTask(BaseModel):
    """队列任务模型"""
    
    task_id: str = Field(..., description="任务ID")
    job_id: str = Field(..., description="调度任务ID")
    workflow_id: str = Field(..., description="工作流ID")
    workflow_input: Dict[str, Any] = Field(default_factory=dict, description="工作流输入")
    
    priority: int = Field(default=5, description="优先级(1-10,数字越小优先级越高)")
    
    # 时间信息
    created_at: datetime = Field(default_factory=datetime.utcnow)
    scheduled_time: Optional[datetime] = Field(None, description="预定执行时间")
    started_at: Optional[datetime] = Field(None, description="开始处理时间")
    completed_at: Optional[datetime] = Field(None, description="完成时间")
    
    # 状态信息
    status: TaskStatus = Field(default=TaskStatus.QUEUED)
    retry_count: int = Field(default=0, description="重试次数")
    max_retries: int = Field(default=3, description="最大重试次数")
    
    # 执行信息
    worker_id: Optional[str] = Field(None, description="处理的工作者ID")
    execution_timeout: int = Field(default=3600, description="执行超时时间(秒)")
    
    # 元数据
    metadata: Dict[str, Any] = Field(default_factory=dict, description="附加元数据")
    
    class Config:
        json_encoders = {
            datetime: lambda v: v.isoformat() if v else None
        }


class TaskQueue:
    """
    Redis任务队列管理器
    
    提供分布式任务队列功能，支持：
    - 优先级队列
    - 延时任务
    - 失败重试  
    - 队列监控
    """
    
    def __init__(self, redis_url: str = "redis://localhost:6379/0", 
                 queue_name: str = "workflow_tasks",
                 max_retries: int = 3):
        """初始化任务队列
        
        Args:
            redis_url: Redis连接URL
            queue_name: 队列名称
            max_retries: 最大重试次数
        """
        self.redis_url = redis_url
        self.queue_name = queue_name
        self.max_retries = max_retries
        
        # Redis连接池
        self._redis_pool = None
        self._redis = None
        
        # 队列Key命名
        self.queue_key = f"queue:{queue_name}"
        self.processing_key = f"processing:{queue_name}"  
        self.failed_key = f"failed:{queue_name}"
        self.completed_key = f"completed:{queue_name}"
        self.delayed_key = f"delayed:{queue_name}"
        self.stats_key = f"stats:{queue_name}"
        
        logger.info(f"任务队列初始化: {queue_name}")
    
    async def connect(self):
        """建立Redis连接"""
        try:
            self._redis_pool = aioredis.ConnectionPool.from_url(
                self.redis_url, decode_responses=True
            )
            self._redis = aioredis.Redis(connection_pool=self._redis_pool)
            
            # 测试连接
            await self._redis.ping()
            logger.info("Redis连接建立成功")
            
        except Exception as e:
            logger.error(f"Redis连接失败: {e}")
            raise
    
    async def disconnect(self):
        """关闭Redis连接"""
        try:
            if self._redis:
                await self._redis.close()
            if self._redis_pool:
                await self._redis_pool.disconnect()
            logger.info("Redis连接已关闭")
        except Exception as e:
            logger.error(f"关闭Redis连接失败: {e}")
    
    async def enqueue(self, task: QueueTask, delay: Optional[int] = None) -> bool:
        """将任务加入队列
        
        Args:
            task: 队列任务
            delay: 延时秒数，None表示立即执行
            
        Returns:
            bool: 是否成功入队
        """
        try:
            task_data = task.json()
            
            if delay and delay > 0:
                # 延时任务，加入延时队列
                execute_time = datetime.utcnow() + timedelta(seconds=delay)
                score = execute_time.timestamp()
                
                await self._redis.zadd(self.delayed_key, {task_data: score})
                logger.info(f"任务加入延时队列: {task.task_id}, 延时: {delay}秒")
            else:
                # 立即执行任务，按优先级加入队列
                priority_score = task.priority
                await self._redis.zadd(self.queue_key, {task_data: priority_score})
                logger.info(f"任务加入执行队列: {task.task_id}, 优先级: {task.priority}")
            
            # 更新统计信息
            await self._update_stats("enqueued", 1)
            return True
            
        except Exception as e:
            logger.error(f"任务入队失败: {task.task_id}, 错误: {e}")
            return False
    
    async def dequeue(self, worker_id: str, timeout: int = 30) -> Optional[QueueTask]:
        """从队列中获取任务
        
        Args:
            worker_id: 工作者ID
            timeout: 等待超时时间
            
        Returns:
            QueueTask: 队列任务，无任务时返回None
        """
        try:
            # 首先处理延时任务
            await self._process_delayed_tasks()
            
            # 从优先级队列中获取任务（阻塞式）
            result = await self._redis.bzpopmin(self.queue_key, timeout=timeout)
            
            if not result:
                return None
            
            queue_name, task_data, score = result
            task = QueueTask.parse_raw(task_data)
            
            # 标记任务为处理中
            task.status = TaskStatus.PROCESSING
            task.worker_id = worker_id
            task.started_at = datetime.utcnow()
            
            # 移入处理队列
            processing_data = task.json()
            await self._redis.hset(self.processing_key, task.task_id, processing_data)
            
            logger.info(f"任务出队: {task.task_id}, 工作者: {worker_id}")
            await self._update_stats("dequeued", 1)
            
            return task
            
        except Exception as e:
            logger.error(f"任务出队失败, 工作者: {worker_id}, 错误: {e}")
            return None
    
    async def complete_task(self, task_id: str, result_data: Optional[Dict[str, Any]] = None) -> bool:
        """标记任务完成
        
        Args:
            task_id: 任务ID
            result_data: 执行结果数据
            
        Returns:
            bool: 是否成功标记完成
        """
        try:
            # 从处理队列中获取任务
            task_data = await self._redis.hget(self.processing_key, task_id)
            if not task_data:
                logger.error(f"处理队列中未找到任务: {task_id}")
                return False
            
            task = QueueTask.parse_raw(task_data)
            
            # 更新任务状态
            task.status = TaskStatus.COMPLETED
            task.completed_at = datetime.utcnow()
            if result_data:
                task.metadata.update(result_data)
            
            # 移入完成队列
            completed_data = task.json()
            await self._redis.hset(self.completed_key, task_id, completed_data)
            
            # 从处理队列中删除
            await self._redis.hdel(self.processing_key, task_id)
            
            logger.info(f"任务完成: {task_id}")
            await self._update_stats("completed", 1)
            
            return True
            
        except Exception as e:
            logger.error(f"标记任务完成失败: {task_id}, 错误: {e}")
            return False
    
    async def fail_task(self, task_id: str, error_message: str, 
                       can_retry: bool = True) -> bool:
        """标记任务失败
        
        Args:
            task_id: 任务ID
            error_message: 错误信息
            can_retry: 是否可以重试
            
        Returns:
            bool: 是否成功处理失败
        """
        try:
            # 从处理队列中获取任务
            task_data = await self._redis.hget(self.processing_key, task_id)
            if not task_data:
                logger.error(f"处理队列中未找到任务: {task_id}")
                return False
            
            task = QueueTask.parse_raw(task_data)
            
            # 更新错误信息
            task.metadata['error_message'] = error_message
            task.metadata['failed_at'] = datetime.utcnow().isoformat()
            
            # 检查是否可以重试
            if can_retry and task.retry_count < task.max_retries:
                # 重试：重新加入队列
                task.retry_count += 1
                task.status = TaskStatus.QUEUED
                task.worker_id = None
                task.started_at = None
                
                # 计算重试延时（指数退避）
                retry_delay = min(60 * (2 ** task.retry_count), 3600)  # 最大1小时
                
                await self.enqueue(task, delay=retry_delay)
                logger.info(f"任务重试: {task_id}, 第{task.retry_count}次, 延时{retry_delay}秒")
                
            else:
                # 不能重试或已达最大重试次数，标记为最终失败
                task.status = TaskStatus.FAILED
                task.completed_at = datetime.utcnow()
                
                # 移入失败队列
                failed_data = task.json()
                await self._redis.hset(self.failed_key, task_id, failed_data)
                
                logger.error(f"任务最终失败: {task_id}, 重试次数: {task.retry_count}")
                await self._update_stats("failed", 1)
            
            # 从处理队列中删除
            await self._redis.hdel(self.processing_key, task_id)
            
            return True
            
        except Exception as e:
            logger.error(f"标记任务失败失败: {task_id}, 错误: {e}")
            return False
    
    async def cancel_task(self, task_id: str) -> bool:
        """取消任务
        
        Args:
            task_id: 任务ID
            
        Returns:
            bool: 是否成功取消
        """
        try:
            # 尝试从各个队列中删除任务
            cancelled = False
            
            # 1. 从主队列删除
            tasks = await self._redis.zrange(self.queue_key, 0, -1, withscores=True)
            for task_data, score in tasks:
                task = QueueTask.parse_raw(task_data)
                if task.task_id == task_id:
                    await self._redis.zrem(self.queue_key, task_data)
                    cancelled = True
                    break
            
            # 2. 从延时队列删除
            if not cancelled:
                delayed_tasks = await self._redis.zrange(self.delayed_key, 0, -1, withscores=True)
                for task_data, score in delayed_tasks:
                    task = QueueTask.parse_raw(task_data)
                    if task.task_id == task_id:
                        await self._redis.zrem(self.delayed_key, task_data)
                        cancelled = True
                        break
            
            # 3. 从处理队列删除（如果任务正在处理中）
            if not cancelled:
                task_data = await self._redis.hget(self.processing_key, task_id)
                if task_data:
                    await self._redis.hdel(self.processing_key, task_id)
                    cancelled = True
            
            if cancelled:
                logger.info(f"任务已取消: {task_id}")
                await self._update_stats("cancelled", 1)
                return True
            else:
                logger.warning(f"未找到要取消的任务: {task_id}")
                return False
                
        except Exception as e:
            logger.error(f"取消任务失败: {task_id}, 错误: {e}")
            return False
    
    async def get_task_status(self, task_id: str) -> Optional[QueueTask]:
        """获取任务状态
        
        Args:
            task_id: 任务ID
            
        Returns:
            QueueTask: 任务信息，不存在返回None
        """
        try:
            # 按顺序查找：处理中 -> 完成 -> 失败 -> 队列中 -> 延时队列
            
            # 1. 处理队列
            task_data = await self._redis.hget(self.processing_key, task_id)
            if task_data:
                return QueueTask.parse_raw(task_data)
            
            # 2. 完成队列
            task_data = await self._redis.hget(self.completed_key, task_id)
            if task_data:
                return QueueTask.parse_raw(task_data)
            
            # 3. 失败队列
            task_data = await self._redis.hget(self.failed_key, task_id)
            if task_data:
                return QueueTask.parse_raw(task_data)
            
            # 4. 主队列
            tasks = await self._redis.zrange(self.queue_key, 0, -1)
            for task_data in tasks:
                task = QueueTask.parse_raw(task_data)
                if task.task_id == task_id:
                    return task
            
            # 5. 延时队列
            delayed_tasks = await self._redis.zrange(self.delayed_key, 0, -1)
            for task_data in delayed_tasks:
                task = QueueTask.parse_raw(task_data)
                if task.task_id == task_id:
                    return task
            
            return None
            
        except Exception as e:
            logger.error(f"获取任务状态失败: {task_id}, 错误: {e}")
            return None
    
    async def get_queue_stats(self) -> Dict[str, Any]:
        """获取队列统计信息
        
        Returns:
            Dict: 队列统计数据
        """
        try:
            # 获取各队列长度
            queued_count = await self._redis.zcard(self.queue_key)
            delayed_count = await self._redis.zcard(self.delayed_key)
            processing_count = await self._redis.hlen(self.processing_key)
            completed_count = await self._redis.hlen(self.completed_key)
            failed_count = await self._redis.hlen(self.failed_key)
            
            # 获取历史统计
            stats_data = await self._redis.hgetall(self.stats_key)
            
            return {
                'queue_name': self.queue_name,
                'current': {
                    'queued': queued_count,
                    'delayed': delayed_count,
                    'processing': processing_count,
                    'completed': completed_count,
                    'failed': failed_count,
                    'total': queued_count + delayed_count + processing_count + completed_count + failed_count
                },
                'historical': {
                    'total_enqueued': int(stats_data.get('enqueued', 0)),
                    'total_dequeued': int(stats_data.get('dequeued', 0)),
                    'total_completed': int(stats_data.get('completed', 0)),
                    'total_failed': int(stats_data.get('failed', 0)),
                    'total_cancelled': int(stats_data.get('cancelled', 0))
                },
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"获取队列统计失败: {e}")
            return {'error': str(e)}
    
    async def cleanup_completed_tasks(self, keep_days: int = 7) -> int:
        """清理已完成的任务
        
        Args:
            keep_days: 保留天数
            
        Returns:
            int: 清理的任务数量
        """
        try:
            cutoff_time = datetime.utcnow() - timedelta(days=keep_days)
            
            cleaned_count = 0
            
            # 清理完成队列
            completed_tasks = await self._redis.hgetall(self.completed_key)
            for task_id, task_data in completed_tasks.items():
                task = QueueTask.parse_raw(task_data)
                if task.completed_at and task.completed_at < cutoff_time:
                    await self._redis.hdel(self.completed_key, task_id)
                    cleaned_count += 1
            
            # 清理失败队列
            failed_tasks = await self._redis.hgetall(self.failed_key)
            for task_id, task_data in failed_tasks.items():
                task = QueueTask.parse_raw(task_data)
                if task.completed_at and task.completed_at < cutoff_time:
                    await self._redis.hdel(self.failed_key, task_id)
                    cleaned_count += 1
            
            logger.info(f"清理完成任务: {cleaned_count}个, 保留{keep_days}天")
            return cleaned_count
            
        except Exception as e:
            logger.error(f"清理完成任务失败: {e}")
            return 0
    
    async def _process_delayed_tasks(self):
        """处理延时任务（将到期的任务移入主队列）"""
        try:
            now = datetime.utcnow().timestamp()
            
            # 获取到期的延时任务
            expired_tasks = await self._redis.zrangebyscore(
                self.delayed_key, 0, now, withscores=True
            )
            
            if expired_tasks:
                for task_data, score in expired_tasks:
                    task = QueueTask.parse_raw(task_data)
                    
                    # 移入主队列
                    priority_score = task.priority
                    await self._redis.zadd(self.queue_key, {task_data: priority_score})
                    
                    # 从延时队列删除
                    await self._redis.zrem(self.delayed_key, task_data)
                    
                    logger.debug(f"延时任务到期移入主队列: {task.task_id}")
                
                logger.info(f"处理到期延时任务: {len(expired_tasks)}个")
            
        except Exception as e:
            logger.error(f"处理延时任务失败: {e}")
    
    async def _update_stats(self, metric: str, value: int):
        """更新统计信息"""
        try:
            await self._redis.hincrby(self.stats_key, metric, value)
        except Exception as e:
            logger.error(f"更新统计信息失败: {metric}={value}, 错误: {e}")
    
    async def list_tasks(self, status: Optional[TaskStatus] = None, 
                        limit: int = 100) -> List[QueueTask]:
        """列出任务
        
        Args:
            status: 过滤状态，None表示所有状态
            limit: 返回数量限制
            
        Returns:
            List[QueueTask]: 任务列表
        """
        try:
            tasks = []
            
            if status is None or status == TaskStatus.QUEUED:
                # 主队列任务
                queue_tasks = await self._redis.zrange(self.queue_key, 0, limit-1)
                for task_data in queue_tasks:
                    task = QueueTask.parse_raw(task_data)
                    tasks.append(task)
                
                # 延时队列任务
                if len(tasks) < limit:
                    delayed_tasks = await self._redis.zrange(self.delayed_key, 0, limit-len(tasks)-1)
                    for task_data in delayed_tasks:
                        task = QueueTask.parse_raw(task_data)
                        tasks.append(task)
            
            if status is None or status == TaskStatus.PROCESSING:
                # 处理中任务
                if len(tasks) < limit:
                    processing_tasks = await self._redis.hgetall(self.processing_key)
                    for task_data in list(processing_tasks.values())[:limit-len(tasks)]:
                        task = QueueTask.parse_raw(task_data)
                        tasks.append(task)
            
            if status is None or status == TaskStatus.COMPLETED:
                # 已完成任务
                if len(tasks) < limit:
                    completed_tasks = await self._redis.hgetall(self.completed_key)
                    for task_data in list(completed_tasks.values())[:limit-len(tasks)]:
                        task = QueueTask.parse_raw(task_data)
                        tasks.append(task)
            
            if status is None or status == TaskStatus.FAILED:
                # 失败任务
                if len(tasks) < limit:
                    failed_tasks = await self._redis.hgetall(self.failed_key)
                    for task_data in list(failed_tasks.values())[:limit-len(tasks)]:
                        task = QueueTask.parse_raw(task_data)
                        tasks.append(task)
            
            # 按创建时间排序
            tasks.sort(key=lambda x: x.created_at, reverse=True)
            
            return tasks[:limit]
            
        except Exception as e:
            logger.error(f"列出任务失败: {e}")
            return []