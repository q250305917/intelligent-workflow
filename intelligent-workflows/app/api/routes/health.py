"""
健康检查路由
提供应用健康状态检查和系统监控信息
"""

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from datetime import datetime
import psutil
import os
from typing import Dict, Any

from app.config import get_settings, Settings

router = APIRouter()


class HealthResponse(BaseModel):
    """健康检查响应模型"""
    status: str  # 健康状态：healthy, unhealthy
    timestamp: datetime  # 检查时间戳
    uptime: str  # 运行时间
    version: str  # 应用版本
    environment: str  # 运行环境


class SystemInfoResponse(BaseModel):
    """系统信息响应模型"""
    status: str
    timestamp: datetime
    application: Dict[str, Any]  # 应用信息
    system: Dict[str, Any]  # 系统信息
    resources: Dict[str, Any]  # 资源使用情况


# 应用启动时间（用于计算运行时长）
START_TIME = datetime.now()


@router.get("/health", response_model=HealthResponse, summary="基础健康检查")
async def health_check(settings: Settings = Depends(get_settings)):
    """
    基础健康检查端点
    返回应用的基本健康状态信息
    """
    current_time = datetime.now()
    uptime = current_time - START_TIME
    
    # 格式化运行时间
    uptime_str = format_uptime(uptime.total_seconds())
    
    return HealthResponse(
        status="healthy",
        timestamp=current_time,
        uptime=uptime_str,
        version=settings.APP_VERSION,
        environment=settings.ENVIRONMENT
    )


@router.get("/health/detailed", response_model=SystemInfoResponse, summary="详细系统信息")
async def detailed_health_check(settings: Settings = Depends(get_settings)):
    """
    详细健康检查端点
    返回详细的系统信息和资源使用情况
    """
    current_time = datetime.now()
    uptime = current_time - START_TIME
    
    try:
        # 获取系统资源信息
        cpu_percent = psutil.cpu_percent(interval=1)
        memory = psutil.virtual_memory()
        disk = psutil.disk_usage('/')
        
        # 获取进程信息
        process = psutil.Process()
        process_memory = process.memory_info()
        
        status = "healthy"
        
        # 简单的健康检查逻辑
        if cpu_percent > 90 or memory.percent > 90:
            status = "degraded"
        if cpu_percent > 95 or memory.percent > 95:
            status = "unhealthy"
            
    except Exception as e:
        status = "unhealthy"
        cpu_percent = 0
        memory = None
        disk = None
        process_memory = None
    
    return SystemInfoResponse(
        status=status,
        timestamp=current_time,
        application={
            "name": settings.APP_NAME,
            "version": settings.APP_VERSION,
            "environment": settings.ENVIRONMENT,
            "debug": settings.DEBUG,
            "uptime": format_uptime(uptime.total_seconds()),
            "pid": os.getpid()
        },
        system={
            "platform": os.name,
            "python_version": f"{os.sys.version_info.major}.{os.sys.version_info.minor}.{os.sys.version_info.micro}",
            "cpu_count": psutil.cpu_count(),
            "boot_time": datetime.fromtimestamp(psutil.boot_time()).isoformat()
        },
        resources={
            "cpu": {
                "usage_percent": cpu_percent,
                "count": psutil.cpu_count()
            },
            "memory": {
                "total": memory.total if memory else 0,
                "available": memory.available if memory else 0,
                "usage_percent": memory.percent if memory else 0,
                "process_rss": process_memory.rss if process_memory else 0,
                "process_vms": process_memory.vms if process_memory else 0
            },
            "disk": {
                "total": disk.total if disk else 0,
                "used": disk.used if disk else 0,
                "free": disk.free if disk else 0,
                "usage_percent": (disk.used / disk.total * 100) if disk else 0
            }
        }
    )


@router.get("/health/ready", summary="就绪检查")
async def readiness_check(settings: Settings = Depends(get_settings)):
    """
    就绪检查端点
    检查应用是否已准备好接收流量
    """
    # 检查必要的目录是否存在
    workflows_dir_exists = os.path.exists(settings.workflow.WORKFLOWS_DIR)
    
    # 检查配置是否正常
    config_valid = True
    try:
        # 验证关键配置
        if not settings.APP_NAME or not settings.APP_VERSION:
            config_valid = False
    except Exception:
        config_valid = False
    
    is_ready = workflows_dir_exists and config_valid
    
    return {
        "status": "ready" if is_ready else "not_ready",
        "timestamp": datetime.now(),
        "checks": {
            "workflows_directory": workflows_dir_exists,
            "configuration": config_valid
        }
    }


@router.get("/health/live", summary="存活检查")
async def liveness_check():
    """
    存活检查端点
    简单检查应用是否还在运行
    """
    return {
        "status": "alive",
        "timestamp": datetime.now(),
        "message": "应用正在运行"
    }


def format_uptime(seconds: float) -> str:
    """
    格式化运行时间
    将秒数转换为可读的时间格式
    """
    days = int(seconds // 86400)
    hours = int((seconds % 86400) // 3600)
    minutes = int((seconds % 3600) // 60)
    seconds = int(seconds % 60)
    
    parts = []
    if days > 0:
        parts.append(f"{days}天")
    if hours > 0:
        parts.append(f"{hours}小时")
    if minutes > 0:
        parts.append(f"{minutes}分钟")
    if seconds > 0 or not parts:
        parts.append(f"{seconds}秒")
    
    return " ".join(parts)