# -*- coding: utf-8 -*-
"""
调度器监控模块

提供调度系统的实时监控、统计分析和告警功能：
- 实时性能指标监控
- 任务执行统计分析
- 异常检测和告警
- 趋势分析和报告
"""

import asyncio
import logging
from typing import Dict, List, Optional, Any, Callable
from datetime import datetime, timedelta
from collections import defaultdict, deque
from dataclasses import dataclass, field
from enum import Enum

from .models import ScheduleJob, JobStatus
from .queue import TaskQueue, TaskStatus

logger = logging.getLogger(__name__)


class AlertLevel(str, Enum):
    """告警级别"""
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"
    CRITICAL = "critical"


@dataclass
class Alert:
    """告警信息"""
    id: str
    level: AlertLevel
    title: str
    message: str
    source: str  # 告警来源
    metric_name: str  # 指标名称
    metric_value: Any  # 指标值
    threshold: Any  # 阈值
    timestamp: datetime = field(default_factory=datetime.utcnow)
    acknowledged: bool = False
    resolved: bool = False


@dataclass
class MetricPoint:
    """指标数据点"""
    timestamp: datetime
    value: float
    labels: Dict[str, str] = field(default_factory=dict)


class SchedulerMonitor:
    """
    调度器监控器
    
    提供全面的调度系统监控功能：
    - 实时指标收集和存储
    - 基于阈值的自动告警
    - 性能趋势分析
    - 健康状态评估
    """
    
    def __init__(self, task_queue: Optional[TaskQueue] = None,
                 metric_retention_hours: int = 24,
                 alert_check_interval: int = 60):
        """初始化监控器
        
        Args:
            task_queue: 任务队列实例
            metric_retention_hours: 指标保留时间（小时）
            alert_check_interval: 告警检查间隔（秒）
        """
        self.task_queue = task_queue
        self.metric_retention_hours = metric_retention_hours
        self.alert_check_interval = alert_check_interval
        
        # 指标数据存储（时间序列）
        self._metrics: Dict[str, deque] = defaultdict(
            lambda: deque(maxlen=metric_retention_hours * 60)  # 每分钟一个点
        )
        
        # 告警存储
        self._alerts: Dict[str, Alert] = {}
        self._alert_rules: List[Dict[str, Any]] = []
        
        # 统计缓存
        self._stats_cache: Dict[str, Any] = {}
        self._cache_ttl: int = 30  # 缓存30秒
        self._last_cache_update: Optional[datetime] = None
        
        # 监控状态
        self._is_running = False
        self._monitor_task: Optional[asyncio.Task] = None
        
        # 事件回调
        self._alert_callbacks: List[Callable[[Alert], None]] = []
        
        # 初始化默认告警规则
        self._setup_default_alert_rules()
        
        logger.info("调度器监控器初始化完成")
    
    def _setup_default_alert_rules(self):
        """设置默认告警规则"""
        default_rules = [
            {
                'name': 'high_failed_job_rate',
                'metric': 'job_failure_rate',
                'threshold': 0.3,  # 30%
                'operator': '>',
                'level': AlertLevel.WARNING,
                'title': '任务失败率过高',
                'message_template': '任务失败率达到 {value:.1%}，超过阈值 {threshold:.1%}'
            },
            {
                'name': 'queue_size_too_large',
                'metric': 'queue_total_size',
                'threshold': 1000,
                'operator': '>',
                'level': AlertLevel.WARNING,
                'title': '队列积压过多',
                'message_template': '队列中待处理任务数为 {value}，超过阈值 {threshold}'
            },
            {
                'name': 'worker_utilization_high',
                'metric': 'worker_utilization',
                'threshold': 0.9,  # 90%
                'operator': '>',
                'level': AlertLevel.WARNING,
                'title': '工作者利用率过高',
                'message_template': '工作者利用率为 {value:.1%}，超过阈值 {threshold:.1%}'
            },
            {
                'name': 'avg_execution_time_high',
                'metric': 'avg_execution_time',
                'threshold': 300,  # 5分钟
                'operator': '>',
                'level': AlertLevel.WARNING,
                'title': '平均执行时间过长',
                'message_template': '平均执行时间为 {value:.1f}秒，超过阈值 {threshold}秒'
            },
            {
                'name': 'no_completed_jobs',
                'metric': 'completed_jobs_last_hour',
                'threshold': 0,
                'operator': '==',
                'level': AlertLevel.ERROR,
                'title': '过去1小时无任务完成',
                'message_template': '过去1小时内没有任务成功完成，可能存在系统问题'
            }
        ]
        
        for rule in default_rules:
            self.add_alert_rule(**rule)
    
    async def start(self):
        """启动监控器"""
        if self._is_running:
            logger.warning("监控器已在运行中")
            return
        
        self._is_running = True
        self._monitor_task = asyncio.create_task(self._monitor_loop())
        logger.info("调度器监控器已启动")
    
    async def stop(self):
        """停止监控器"""
        if not self._is_running:
            return
        
        self._is_running = False
        
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
        
        logger.info("调度器监控器已停止")
    
    async def _monitor_loop(self):
        """监控主循环"""
        try:
            while self._is_running:
                try:
                    # 收集指标
                    await self._collect_metrics()
                    
                    # 检查告警
                    await self._check_alerts()
                    
                    # 清理过期数据
                    self._cleanup_expired_data()
                    
                    await asyncio.sleep(self.alert_check_interval)
                    
                except Exception as e:
                    logger.error(f"监控循环异常: {e}")
                    await asyncio.sleep(5)  # 短暂休眠避免错误循环
                    
        except asyncio.CancelledError:
            logger.info("监控循环被取消")
        except Exception as e:
            logger.error(f"监控循环致命错误: {e}")
    
    async def _collect_metrics(self):
        """收集系统指标"""
        try:
            timestamp = datetime.utcnow()
            
            # 收集队列指标
            if self.task_queue:
                queue_stats = await self.task_queue.get_queue_stats()
                current = queue_stats.get('current', {})
                
                # 队列大小指标
                self._add_metric('queue_total_size', current.get('total', 0), timestamp)
                self._add_metric('queue_pending_size', current.get('queued', 0), timestamp)
                self._add_metric('queue_processing_size', current.get('processing', 0), timestamp)
                self._add_metric('queue_failed_size', current.get('failed', 0), timestamp)
                self._add_metric('queue_completed_size', current.get('completed', 0), timestamp)
                
                # 历史统计指标
                historical = queue_stats.get('historical', {})
                total_processed = historical.get('total_completed', 0) + historical.get('total_failed', 0)
                if total_processed > 0:
                    failure_rate = historical.get('total_failed', 0) / total_processed
                    self._add_metric('job_failure_rate', failure_rate, timestamp)
            
            # 记录收集时间
            self._add_metric('metrics_collection_timestamp', timestamp.timestamp(), timestamp)
            
        except Exception as e:
            logger.error(f"收集指标失败: {e}")
    
    def _add_metric(self, name: str, value: float, timestamp: datetime, 
                   labels: Optional[Dict[str, str]] = None):
        """添加指标数据点
        
        Args:
            name: 指标名称
            value: 指标值
            timestamp: 时间戳
            labels: 标签
        """
        point = MetricPoint(
            timestamp=timestamp,
            value=value,
            labels=labels or {}
        )
        
        self._metrics[name].append(point)
    
    async def _check_alerts(self):
        """检查告警规则"""
        try:
            for rule in self._alert_rules:
                await self._evaluate_alert_rule(rule)
        except Exception as e:
            logger.error(f"检查告警失败: {e}")
    
    async def _evaluate_alert_rule(self, rule: Dict[str, Any]):
        """评估单个告警规则
        
        Args:
            rule: 告警规则
        """
        try:
            metric_name = rule['metric']
            threshold = rule['threshold']
            operator = rule['operator']
            
            # 获取最新指标值
            current_value = await self._get_latest_metric_value(metric_name)
            
            if current_value is None:
                return
            
            # 评估条件
            triggered = False
            if operator == '>':
                triggered = current_value > threshold
            elif operator == '<':
                triggered = current_value < threshold
            elif operator == '>=':
                triggered = current_value >= threshold
            elif operator == '<=':
                triggered = current_value <= threshold
            elif operator == '==':
                triggered = current_value == threshold
            elif operator == '!=':
                triggered = current_value != threshold
            
            alert_id = f"{rule['name']}_{metric_name}"
            
            if triggered:
                # 触发告警
                if alert_id not in self._alerts or self._alerts[alert_id].resolved:
                    alert = Alert(
                        id=alert_id,
                        level=rule['level'],
                        title=rule['title'],
                        message=rule['message_template'].format(
                            value=current_value,
                            threshold=threshold
                        ),
                        source='monitor',
                        metric_name=metric_name,
                        metric_value=current_value,
                        threshold=threshold
                    )
                    
                    self._alerts[alert_id] = alert
                    await self._fire_alert(alert)
            else:
                # 解除告警
                if alert_id in self._alerts and not self._alerts[alert_id].resolved:
                    self._alerts[alert_id].resolved = True
                    await self._resolve_alert(self._alerts[alert_id])
                    
        except Exception as e:
            logger.error(f"评估告警规则失败 {rule.get('name', 'unknown')}: {e}")
    
    async def _get_latest_metric_value(self, metric_name: str) -> Optional[float]:
        """获取最新指标值
        
        Args:
            metric_name: 指标名称
            
        Returns:
            Optional[float]: 最新值，无数据返回None
        """
        if metric_name not in self._metrics or not self._metrics[metric_name]:
            return None
        
        # 获取最新数据点
        latest_point = self._metrics[metric_name][-1]
        return latest_point.value
    
    async def _fire_alert(self, alert: Alert):
        """触发告警
        
        Args:
            alert: 告警信息
        """
        logger.warning(f"触发告警: {alert.title} - {alert.message}")
        
        # 调用告警回调
        for callback in self._alert_callbacks:
            try:
                if asyncio.iscoroutinefunction(callback):
                    await callback(alert)
                else:
                    callback(alert)
            except Exception as e:
                logger.error(f"告警回调执行失败: {e}")
    
    async def _resolve_alert(self, alert: Alert):
        """解除告警
        
        Args:
            alert: 告警信息
        """
        logger.info(f"解除告警: {alert.title}")
    
    def _cleanup_expired_data(self):
        """清理过期数据"""
        try:
            cutoff_time = datetime.utcnow() - timedelta(hours=self.metric_retention_hours)
            
            # 清理指标数据
            for metric_name, points in self._metrics.items():
                while points and points[0].timestamp < cutoff_time:
                    points.popleft()
            
            # 清理已解决的告警（保留24小时）
            alert_cutoff = datetime.utcnow() - timedelta(hours=24)
            expired_alerts = []
            
            for alert_id, alert in self._alerts.items():
                if alert.resolved and alert.timestamp < alert_cutoff:
                    expired_alerts.append(alert_id)
            
            for alert_id in expired_alerts:
                del self._alerts[alert_id]
                
        except Exception as e:
            logger.error(f"清理过期数据失败: {e}")
    
    def add_alert_rule(self, name: str, metric: str, threshold: Any, operator: str,
                      level: AlertLevel, title: str, message_template: str):
        """添加告警规则
        
        Args:
            name: 规则名称
            metric: 监控指标
            threshold: 阈值
            operator: 比较操作符
            level: 告警级别
            title: 告警标题
            message_template: 消息模板
        """
        rule = {
            'name': name,
            'metric': metric,
            'threshold': threshold,
            'operator': operator,
            'level': level,
            'title': title,
            'message_template': message_template
        }
        
        # 移除同名规则
        self._alert_rules = [r for r in self._alert_rules if r['name'] != name]
        
        # 添加新规则
        self._alert_rules.append(rule)
        
        logger.info(f"添加告警规则: {name}")
    
    def remove_alert_rule(self, name: str) -> bool:
        """移除告警规则
        
        Args:
            name: 规则名称
            
        Returns:
            bool: 是否成功移除
        """
        original_count = len(self._alert_rules)
        self._alert_rules = [r for r in self._alert_rules if r['name'] != name]
        
        removed = len(self._alert_rules) < original_count
        if removed:
            logger.info(f"移除告警规则: {name}")
        
        return removed
    
    def add_alert_callback(self, callback: Callable[[Alert], None]):
        """添加告警回调函数
        
        Args:
            callback: 回调函数
        """
        self._alert_callbacks.append(callback)
        logger.info("添加告警回调函数")
    
    def remove_alert_callback(self, callback: Callable[[Alert], None]):
        """移除告警回调函数
        
        Args:
            callback: 回调函数
        """
        try:
            self._alert_callbacks.remove(callback)
            logger.info("移除告警回调函数")
        except ValueError:
            pass
    
    async def get_metrics(self, metric_name: str, 
                         start_time: Optional[datetime] = None,
                         end_time: Optional[datetime] = None) -> List[MetricPoint]:
        """获取指标数据
        
        Args:
            metric_name: 指标名称
            start_time: 开始时间
            end_time: 结束时间
            
        Returns:
            List[MetricPoint]: 指标数据点列表
        """
        if metric_name not in self._metrics:
            return []
        
        points = list(self._metrics[metric_name])
        
        # 时间过滤
        if start_time:
            points = [p for p in points if p.timestamp >= start_time]
        
        if end_time:
            points = [p for p in points if p.timestamp <= end_time]
        
        return points
    
    async def get_metric_summary(self, metric_name: str,
                               hours: int = 1) -> Dict[str, Any]:
        """获取指标摘要统计
        
        Args:
            metric_name: 指标名称
            hours: 统计时间范围（小时）
            
        Returns:
            Dict: 统计摘要
        """
        start_time = datetime.utcnow() - timedelta(hours=hours)
        points = await self.get_metrics(metric_name, start_time=start_time)
        
        if not points:
            return {
                'metric_name': metric_name,
                'time_range_hours': hours,
                'data_points': 0,
                'min': None,
                'max': None,
                'avg': None,
                'latest': None
            }
        
        values = [p.value for p in points]
        
        return {
            'metric_name': metric_name,
            'time_range_hours': hours,
            'data_points': len(points),
            'min': min(values),
            'max': max(values),
            'avg': sum(values) / len(values),
            'latest': values[-1] if values else None,
            'start_time': points[0].timestamp.isoformat(),
            'end_time': points[-1].timestamp.isoformat()
        }
    
    def get_active_alerts(self, level_filter: Optional[AlertLevel] = None) -> List[Alert]:
        """获取活跃告警
        
        Args:
            level_filter: 级别过滤器
            
        Returns:
            List[Alert]: 活跃告警列表
        """
        alerts = [alert for alert in self._alerts.values() 
                 if not alert.resolved and not alert.acknowledged]
        
        if level_filter:
            alerts = [alert for alert in alerts if alert.level == level_filter]
        
        # 按时间倒序排列
        alerts.sort(key=lambda x: x.timestamp, reverse=True)
        
        return alerts
    
    def get_all_alerts(self, limit: int = 100) -> List[Alert]:
        """获取所有告警历史
        
        Args:
            limit: 返回数量限制
            
        Returns:
            List[Alert]: 告警列表
        """
        alerts = list(self._alerts.values())
        alerts.sort(key=lambda x: x.timestamp, reverse=True)
        
        return alerts[:limit]
    
    def acknowledge_alert(self, alert_id: str) -> bool:
        """确认告警
        
        Args:
            alert_id: 告警ID
            
        Returns:
            bool: 是否成功确认
        """
        if alert_id in self._alerts:
            self._alerts[alert_id].acknowledged = True
            logger.info(f"告警已确认: {alert_id}")
            return True
        
        return False
    
    async def get_system_health(self) -> Dict[str, Any]:
        """获取系统健康状态
        
        Returns:
            Dict: 健康状态信息
        """
        try:
            # 获取活跃告警统计
            active_alerts = self.get_active_alerts()
            alert_counts = defaultdict(int)
            for alert in active_alerts:
                alert_counts[alert.level.value] += 1
            
            # 计算健康得分（基于告警）
            health_score = 100.0
            health_score -= alert_counts['critical'] * 25
            health_score -= alert_counts['error'] * 10
            health_score -= alert_counts['warning'] * 5
            health_score = max(0, health_score)
            
            # 确定整体状态
            if health_score >= 90:
                overall_status = 'healthy'
            elif health_score >= 70:
                overall_status = 'warning'
            elif health_score >= 50:
                overall_status = 'degraded'
            else:
                overall_status = 'unhealthy'
            
            # 获取关键指标最新值
            key_metrics = {}
            metric_names = ['job_failure_rate', 'queue_total_size', 'worker_utilization']
            
            for metric_name in metric_names:
                latest_value = await self._get_latest_metric_value(metric_name)
                key_metrics[metric_name] = latest_value
            
            return {
                'overall_status': overall_status,
                'health_score': health_score,
                'active_alerts': {
                    'total': len(active_alerts),
                    'critical': alert_counts['critical'],
                    'error': alert_counts['error'],
                    'warning': alert_counts['warning'],
                    'info': alert_counts['info']
                },
                'key_metrics': key_metrics,
                'monitoring': {
                    'running': self._is_running,
                    'alert_rules_count': len(self._alert_rules),
                    'metrics_tracked': len(self._metrics)
                },
                'timestamp': datetime.utcnow().isoformat()
            }
            
        except Exception as e:
            logger.error(f"获取系统健康状态失败: {e}")
            return {
                'overall_status': 'unknown',
                'error': str(e),
                'timestamp': datetime.utcnow().isoformat()
            }
    
    async def generate_report(self, hours: int = 24) -> Dict[str, Any]:
        """生成监控报告
        
        Args:
            hours: 报告时间范围（小时）
            
        Returns:
            Dict: 监控报告
        """
        try:
            start_time = datetime.utcnow() - timedelta(hours=hours)
            
            # 获取指标摘要
            metric_summaries = {}
            key_metrics = [
                'job_failure_rate', 'queue_total_size', 'queue_pending_size',
                'queue_processing_size', 'avg_execution_time'
            ]
            
            for metric_name in key_metrics:
                summary = await self.get_metric_summary(metric_name, hours)
                metric_summaries[metric_name] = summary
            
            # 获取告警统计
            all_alerts = self.get_all_alerts()
            recent_alerts = [alert for alert in all_alerts 
                           if alert.timestamp >= start_time]
            
            alert_stats = defaultdict(int)
            for alert in recent_alerts:
                alert_stats[alert.level.value] += 1
            
            # 生成报告
            report = {
                'report_period': {
                    'start_time': start_time.isoformat(),
                    'end_time': datetime.utcnow().isoformat(),
                    'duration_hours': hours
                },
                'metrics_summary': metric_summaries,
                'alerts_summary': {
                    'total_alerts': len(recent_alerts),
                    'by_level': dict(alert_stats),
                    'resolved_alerts': len([a for a in recent_alerts if a.resolved]),
                    'unresolved_alerts': len([a for a in recent_alerts if not a.resolved])
                },
                'system_health': await self.get_system_health(),
                'generated_at': datetime.utcnow().isoformat()
            }
            
            return report
            
        except Exception as e:
            logger.error(f"生成监控报告失败: {e}")
            return {
                'error': str(e),
                'generated_at': datetime.utcnow().isoformat()
            }