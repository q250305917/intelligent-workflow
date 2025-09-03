"""
智能工作流系统主应用入口
FastAPI应用初始化和路由配置
"""

from fastapi import FastAPI, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
import uvicorn
from loguru import logger
import os
import sys

from app.config import get_settings, Settings
from app.api.routes import health


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    应用生命周期管理
    处理启动和关闭事件
    """
    # 启动事件
    settings = get_settings()
    
    # 配置日志
    setup_logging(settings)
    
    # 创建必要的目录
    create_directories(settings)
    
    logger.info(f"🚀 {settings.APP_NAME} v{settings.APP_VERSION} 启动中...")
    logger.info(f"📖 API文档: http://{settings.api.HOST}:{settings.api.PORT}{settings.api.DOCS_URL}")
    logger.info(f"🌐 环境: {settings.ENVIRONMENT}")
    
    yield
    
    # 关闭事件
    logger.info("📴 应用正在关闭...")


def setup_logging(settings: Settings):
    """
    配置应用日志
    """
    # 移除默认的日志处理器
    logger.remove()
    
    # 添加控制台日志处理器
    logger.add(
        sys.stderr,
        format=settings.logging.LOG_FORMAT,
        level=settings.logging.LOG_LEVEL,
        colorize=True
    )
    
    # 添加文件日志处理器（如果配置了）
    if settings.logging.LOG_FILE:
        log_dir = os.path.dirname(settings.logging.LOG_FILE)
        if log_dir and not os.path.exists(log_dir):
            os.makedirs(log_dir, exist_ok=True)
            
        logger.add(
            settings.logging.LOG_FILE,
            format=settings.logging.LOG_FORMAT,
            level=settings.logging.LOG_LEVEL,
            rotation="1 day",  # 每天轮转
            retention="30 days",  # 保留30天
            compression="zip"  # 压缩旧日志
        )


def create_directories(settings: Settings):
    """
    创建必要的目录结构
    """
    directories = [
        settings.workflow.WORKFLOWS_DIR,
        "logs"
    ]
    
    for directory in directories:
        if not os.path.exists(directory):
            os.makedirs(directory, exist_ok=True)
            logger.debug(f"📁 创建目录: {directory}")


def create_app() -> FastAPI:
    """
    创建并配置FastAPI应用
    """
    settings = get_settings()
    
    # 创建FastAPI应用实例
    app = FastAPI(
        title=settings.APP_NAME,
        description=settings.DESCRIPTION,
        version=settings.APP_VERSION,
        docs_url=settings.api.DOCS_URL if settings.DEBUG else None,
        openapi_url=settings.api.OPENAPI_URL if settings.DEBUG else None,
        lifespan=lifespan
    )
    
    # 配置CORS中间件
    app.add_middleware(
        CORSMiddleware,
        allow_origins=settings.api.BACKEND_CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    # 全局异常处理器
    @app.exception_handler(Exception)
    async def global_exception_handler(request, exc):
        """全局异常处理"""
        logger.error(f"🚨 未处理的异常: {str(exc)}", exc_info=True)
        return JSONResponse(
            status_code=500,
            content={
                "message": "服务器内部错误",
                "detail": str(exc) if settings.DEBUG else "请联系管理员"
            }
        )
    
    # 包含路由
    setup_routes(app, settings)
    
    return app


def setup_routes(app: FastAPI, settings: Settings):
    """
    设置应用路由
    """
    # 健康检查路由（不需要前缀）
    app.include_router(
        health.router,
        tags=["健康检查"]
    )
    
    # 根路由
    @app.get("/", tags=["根路径"])
    async def root():
        """根路径，返回应用基本信息"""
        return {
            "name": settings.APP_NAME,
            "version": settings.APP_VERSION,
            "description": settings.DESCRIPTION,
            "environment": settings.ENVIRONMENT,
            "docs_url": f"{settings.api.DOCS_URL}" if settings.DEBUG else None,
            "status": "运行中"
        }
    
    # API v1 路由组（预留给未来的API路由）
    @app.get(f"{settings.api.API_V1_PREFIX}/info", tags=["系统信息"])
    async def get_system_info(settings: Settings = Depends(get_settings)):
        """获取系统信息"""
        return {
            "app_name": settings.APP_NAME,
            "version": settings.APP_VERSION,
            "environment": settings.ENVIRONMENT,
            "debug_mode": settings.DEBUG,
            "workflows_dir": settings.workflow.WORKFLOWS_DIR,
            "max_concurrent_workflows": settings.workflow.MAX_CONCURRENT_WORKFLOWS
        }


# 创建应用实例
app = create_app()


if __name__ == "__main__":
    """
    直接运行此文件时启动开发服务器
    """
    settings = get_settings()
    
    uvicorn.run(
        "app.main:app",
        host=settings.api.HOST,
        port=settings.api.PORT,
        reload=settings.DEBUG,
        log_level=settings.logging.LOG_LEVEL.lower()
    )