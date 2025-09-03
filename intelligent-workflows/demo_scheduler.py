# -*- coding: utf-8 -*-
"""
调度系统演示脚本

展示智能工作流调度系统的核心功能：
- 创建和管理调度任务
- 支持多种调度类型
- 任务执行监控
- 系统健康检查
"""

import asyncio
import logging
from datetime import datetime, timedelta
from pathlib import Path

from app.config import Settings
from app.core.workflow.engine import WorkflowEngine
from app.core.scheduler import (
    SchedulerManager, ScheduleJob, ScheduleType, ScheduleConfig, JobStatus
)

# 设置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


async def create_sample_workflow(engine: WorkflowEngine) -> str:
    """创建示例工作流
    
    Args:
        engine: 工作流引擎
        
    Returns:
        str: 工作流ID
    """
    try:
        # 创建示例工作流
        workflow_id = engine.create_sample_workflow()
        logger.info(f"创建示例工作流: {workflow_id}")
        return workflow_id
    except Exception as e:
        logger.error(f"创建工作流失败: {e}")
        raise


async def demonstrate_cron_scheduling(manager: SchedulerManager, workflow_id: str):
    """演示Cron表达式调度"""
    logger.info("=== 演示Cron表达式调度 ===")
    
    # 创建每分钟执行的任务（仅用于演示）
    config = ScheduleConfig(
        schedule_type=ScheduleType.CRON,
        cron_expression="*/1 * * * *",  # 每分钟执行
        timezone="Asia/Shanghai"
    )
    
    job = ScheduleJob(
        name="定时数据处理任务",
        description="每分钟执行一次的数据处理任务",
        workflow_id=workflow_id,
        schedule_config=config,
        workflow_input={
            "data_source": "database",
            "process_type": "incremental"
        }
    )
    
    # 添加任务
    job_id = await manager.add_schedule_job(job)
    logger.info(f"添加Cron调度任务: {job_id}")
    
    return job_id


async def demonstrate_interval_scheduling(manager: SchedulerManager, workflow_id: str):
    """演示间隔调度"""
    logger.info("=== 演示间隔调度 ===")
    
    # 创建每30秒执行的任务
    config = ScheduleConfig(
        schedule_type=ScheduleType.INTERVAL,
        interval_seconds=30
    )
    
    job = ScheduleJob(
        name="系统监控任务",
        description="每30秒执行的系统监控任务",
        workflow_id=workflow_id,
        schedule_config=config,
        workflow_input={
            "monitor_type": "system_health",
            "collect_metrics": True
        }
    )
    
    job_id = await manager.add_schedule_job(job)
    logger.info(f"添加间隔调度任务: {job_id}")
    
    return job_id


async def demonstrate_date_scheduling(manager: SchedulerManager, workflow_id: str):
    """演示日期调度"""
    logger.info("=== 演示日期调度 ===")
    
    # 创建1分钟后执行的一次性任务
    run_date = datetime.now() + timedelta(minutes=1)
    config = ScheduleConfig(
        schedule_type=ScheduleType.DATE,
        run_date=run_date
    )
    
    job = ScheduleJob(
        name="报告生成任务",
        description="一次性报告生成任务",
        workflow_id=workflow_id,
        schedule_config=config,
        workflow_input={
            "report_type": "monthly",
            "output_format": "pdf"
        }
    )
    
    job_id = await manager.add_schedule_job(job)
    logger.info(f"添加日期调度任务: {job_id}, 执行时间: {run_date}")
    
    return job_id


async def demonstrate_immediate_scheduling(manager: SchedulerManager, workflow_id: str):
    """演示立即调度"""
    logger.info("=== 演示立即调度 ===")
    
    config = ScheduleConfig(
        schedule_type=ScheduleType.IMMEDIATE
    )
    
    job = ScheduleJob(
        name="紧急数据处理",
        description="立即执行的紧急数据处理任务",
        workflow_id=workflow_id,
        schedule_config=config,
        workflow_input={
            "priority": "high",
            "data_source": "urgent_queue"
        }
    )
    
    job_id = await manager.add_schedule_job(job)
    logger.info(f"添加立即调度任务: {job_id}")
    
    return job_id


async def demonstrate_job_management(manager: SchedulerManager, job_ids: list):
    """演示任务管理功能"""
    logger.info("=== 演示任务管理功能 ===")
    
    if not job_ids:
        logger.warning("没有任务可管理")
        return
    
    # 列出所有任务
    all_jobs = manager.list_schedule_jobs()
    logger.info(f"当前共有 {len(all_jobs)} 个调度任务")
    
    for job in all_jobs:
        logger.info(f"  - {job.name} ({job.id[:8]}...) - 状态: {job.status.value}")
    
    # 演示任务控制
    test_job_id = job_ids[0]
    
    # 暂停任务
    logger.info(f"暂停任务: {test_job_id[:8]}...")
    result = await manager.pause_schedule_job(test_job_id)
    logger.info(f"暂停结果: {result}")
    
    # 等待一下
    await asyncio.sleep(2)
    
    # 恢复任务
    logger.info(f"恢复任务: {test_job_id[:8]}...")
    result = await manager.resume_schedule_job(test_job_id)
    logger.info(f"恢复结果: {result}")
    
    # 立即触发任务
    logger.info(f"立即触发任务: {test_job_id[:8]}...")
    result = await manager.trigger_schedule_job(test_job_id)
    logger.info(f"触发结果: {result}")


async def demonstrate_monitoring(manager: SchedulerManager):
    """演示监控功能"""
    logger.info("=== 演示监控功能 ===")
    
    # 获取调度器统计
    stats = await manager.get_scheduler_stats()
    logger.info("调度器统计信息:")
    
    scheduler_stats = stats.get('scheduler', {})
    logger.info(f"  - 总任务数: {scheduler_stats.get('total_jobs', 0)}")
    logger.info(f"  - 运行任务数: {scheduler_stats.get('running_jobs', 0)}")
    logger.info(f"  - 活跃工作者: {scheduler_stats.get('active_workers', 0)}")
    
    queue_stats = stats.get('queue', {})
    if 'current' in queue_stats:
        current = queue_stats['current']
        logger.info(f"  - 队列中任务: {current.get('total', 0)}")
        logger.info(f"    - 等待中: {current.get('queued', 0)}")
        logger.info(f"    - 处理中: {current.get('processing', 0)}")
        logger.info(f"    - 已完成: {current.get('completed', 0)}")
        logger.info(f"    - 已失败: {current.get('failed', 0)}")
    
    # 系统健康检查
    health = await manager.get_system_health()
    logger.info(f"系统健康状态: {health.get('overall_status', 'unknown')}")
    
    # 生成监控报告
    try:
        report = await manager.generate_monitoring_report(hours=1)
        logger.info("成功生成监控报告")
        
        if 'system_health' in report:
            health_info = report['system_health']
            logger.info(f"系统健康得分: {health_info.get('health_score', 'N/A')}")
    except Exception as e:
        logger.error(f"生成监控报告失败: {e}")


async def cleanup_demo_jobs(manager: SchedulerManager, job_ids: list):
    """清理演示任务"""
    logger.info("=== 清理演示任务 ===")
    
    for job_id in job_ids:
        try:
            result = await manager.remove_schedule_job(job_id)
            logger.info(f"移除任务 {job_id[:8]}...: {result}")
        except Exception as e:
            logger.error(f"移除任务失败 {job_id[:8]}...: {e}")


async def main():
    """主演示函数"""
    logger.info("开始调度系统演示")
    
    try:
        # 初始化配置
        settings = Settings()
        logger.info("配置加载完成")
        
        # 初始化工作流引擎
        workflow_engine = WorkflowEngine()
        logger.info("工作流引擎初始化完成")
        
        # 创建示例工作流
        workflow_id = await create_sample_workflow(workflow_engine)
        
        # 初始化调度管理器
        manager = SchedulerManager(settings, workflow_engine)
        logger.info("调度管理器创建完成")
        
        # 启动调度系统
        await manager.start()
        logger.info("调度系统启动完成")
        
        try:
            # 演示各种调度类型
            job_ids = []
            
            # Cron调度
            cron_job_id = await demonstrate_cron_scheduling(manager, workflow_id)
            job_ids.append(cron_job_id)
            
            # 间隔调度
            interval_job_id = await demonstrate_interval_scheduling(manager, workflow_id)
            job_ids.append(interval_job_id)
            
            # 日期调度
            date_job_id = await demonstrate_date_scheduling(manager, workflow_id)
            job_ids.append(date_job_id)
            
            # 立即调度
            immediate_job_id = await demonstrate_immediate_scheduling(manager, workflow_id)
            job_ids.append(immediate_job_id)
            
            # 等待任务开始执行
            logger.info("等待任务开始执行...")
            await asyncio.sleep(5)
            
            # 演示任务管理
            await demonstrate_job_management(manager, job_ids)
            
            # 等待更多执行
            logger.info("等待任务继续执行...")
            await asyncio.sleep(10)
            
            # 演示监控功能
            await demonstrate_monitoring(manager)
            
            # 继续观察一段时间
            logger.info("继续观察调度系统运行...")
            await asyncio.sleep(30)
            
            # 最终监控检查
            await demonstrate_monitoring(manager)
            
            # 清理演示任务
            await cleanup_demo_jobs(manager, job_ids)
            
        finally:
            # 关闭调度系统
            logger.info("关闭调度系统...")
            await manager.shutdown()
            logger.info("调度系统已关闭")
    
    except KeyboardInterrupt:
        logger.info("演示被用户中断")
    except Exception as e:
        logger.error(f"演示过程中发生错误: {e}")
        raise
    finally:
        logger.info("调度系统演示结束")


if __name__ == "__main__":
    # 运行演示
    asyncio.run(main())