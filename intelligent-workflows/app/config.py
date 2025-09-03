"""
智能工作流系统配置管理模块
提供统一的配置管理，支持环境变量和默认值
"""

from pydantic import Field
from pydantic_settings import BaseSettings
from typing import Optional
import os


class DatabaseConfig(BaseSettings):
    """数据库配置"""
    # SQLite数据库路径（开发环境默认）
    DATABASE_URL: str = Field(
        default="sqlite:///./intelligent_workflows.db",
        description="数据库连接URL"
    )
    # PostgreSQL配置（生产环境）
    DB_HOST: Optional[str] = Field(default=None, description="数据库主机")
    DB_PORT: Optional[int] = Field(default=5432, description="数据库端口")
    DB_NAME: Optional[str] = Field(default=None, description="数据库名称")
    DB_USER: Optional[str] = Field(default=None, description="数据库用户名")
    DB_PASSWORD: Optional[str] = Field(default=None, description="数据库密码")

    class Config:
        env_prefix = "DB_"


class APIConfig(BaseSettings):
    """API相关配置"""
    # 服务器配置
    HOST: str = Field(default="127.0.0.1", description="服务器主机地址")
    PORT: int = Field(default=8000, description="服务器端口")
    
    # API配置
    API_V1_PREFIX: str = Field(default="/api/v1", description="API v1路径前缀")
    DOCS_URL: str = Field(default="/docs", description="API文档路径")
    OPENAPI_URL: str = Field(default="/openapi.json", description="OpenAPI规范路径")
    
    # CORS配置
    BACKEND_CORS_ORIGINS: list[str] = Field(
        default=["http://localhost:3000", "http://localhost:8080"], 
        description="允许的跨域源"
    )

    class Config:
        env_prefix = "API_"


class SecurityConfig(BaseSettings):
    """安全相关配置"""
    # JWT密钥
    SECRET_KEY: str = Field(
        default="your-secret-key-change-in-production",
        description="JWT签名密钥"
    )
    ALGORITHM: str = Field(default="HS256", description="JWT算法")
    ACCESS_TOKEN_EXPIRE_MINUTES: int = Field(
        default=30, 
        description="访问令牌过期时间（分钟）"
    )

    class Config:
        env_prefix = "SECURITY_"


class WorkflowConfig(BaseSettings):
    """工作流相关配置"""
    # 工作流文件存储路径
    WORKFLOWS_DIR: str = Field(
        default="./workflows",
        description="工作流配置文件目录"
    )
    
    # 工作流执行配置
    MAX_CONCURRENT_WORKFLOWS: int = Field(
        default=10,
        description="最大并发工作流数量"
    )
    DEFAULT_TIMEOUT: int = Field(
        default=3600,
        description="默认工作流超时时间（秒）"
    )

    class Config:
        env_prefix = "WORKFLOW_"


class SchedulerConfig(BaseSettings):
    """调度器相关配置"""
    # Redis配置
    REDIS_URL: str = Field(
        default="redis://localhost:6379/0",
        description="Redis连接URL"
    )
    
    # 调度器配置
    MAX_WORKERS: int = Field(
        default=10,
        description="最大工作者线程数"
    )
    TIMEZONE: str = Field(
        default="Asia/Shanghai",
        description="调度器时区"
    )
    
    # 队列配置
    QUEUE_NAME: str = Field(
        default="workflow_tasks",
        description="任务队列名称"
    )
    MAX_RETRIES: int = Field(
        default=3,
        description="任务最大重试次数"
    )
    
    # 监控配置
    ENABLE_MONITORING: bool = Field(
        default=True,
        description="是否启用监控"
    )
    METRIC_RETENTION_HOURS: int = Field(
        default=24,
        description="指标数据保留时间（小时）"
    )
    ALERT_CHECK_INTERVAL: int = Field(
        default=60,
        description="告警检查间隔（秒）"
    )
    
    # 清理配置
    CLEANUP_COMPLETED_TASKS_DAYS: int = Field(
        default=7,
        description="清理已完成任务的保留天数"
    )
    AUTO_CLEANUP_ENABLED: bool = Field(
        default=True,
        description="是否启用自动清理"
    )

    class Config:
        env_prefix = "SCHEDULER_"


class LoggingConfig(BaseSettings):
    """日志配置"""
    LOG_LEVEL: str = Field(default="INFO", description="日志级别")
    LOG_FORMAT: str = Field(
        default="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
        description="日志格式"
    )
    LOG_FILE: Optional[str] = Field(
        default="logs/app.log",
        description="日志文件路径"
    )

    class Config:
        env_prefix = "LOG_"


class Settings(BaseSettings):
    """应用主配置类，整合所有配置"""
    
    # 应用基本信息
    APP_NAME: str = Field(default="智能工作流系统", description="应用名称")
    APP_VERSION: str = Field(default="1.0.0", description="应用版本")
    DESCRIPTION: str = Field(
        default="智能化的工作流管理和自动化系统",
        description="应用描述"
    )
    
    # 环境配置
    ENVIRONMENT: str = Field(default="development", description="运行环境")
    DEBUG: bool = Field(default=True, description="调试模式")
    
    # 各模块配置
    database: DatabaseConfig = DatabaseConfig()
    api: APIConfig = APIConfig()
    security: SecurityConfig = SecurityConfig()
    workflow: WorkflowConfig = WorkflowConfig()
    scheduler: SchedulerConfig = SchedulerConfig()
    logging: LoggingConfig = LoggingConfig()

    class Config:
        # 从.env文件加载环境变量
        env_file = ".env"
        env_file_encoding = "utf-8"
        # 区分大小写
        case_sensitive = True


# 创建全局配置实例
settings = Settings()


def get_settings() -> Settings:
    """
    获取应用设置
    用于依赖注入
    """
    return settings


def is_development() -> bool:
    """判断是否为开发环境"""
    return settings.ENVIRONMENT.lower() == "development"


def is_production() -> bool:
    """判断是否为生产环境"""
    return settings.ENVIRONMENT.lower() == "production"


def get_database_url() -> str:
    """
    获取数据库连接URL
    如果设置了PostgreSQL参数，则使用PostgreSQL，否则使用SQLite
    """
    db_config = settings.database
    
    # 如果配置了PostgreSQL参数，使用PostgreSQL
    if all([db_config.DB_HOST, db_config.DB_NAME, db_config.DB_USER, db_config.DB_PASSWORD]):
        return (
            f"postgresql://{db_config.DB_USER}:{db_config.DB_PASSWORD}@"
            f"{db_config.DB_HOST}:{db_config.DB_PORT}/{db_config.DB_NAME}"
        )
    
    # 否则使用SQLite
    return db_config.DATABASE_URL