# 智能工作流系统

一个基于 FastAPI 的智能化工作流管理和自动化系统，提供灵活的工作流编排、执行和监控功能。

## 功能特性

- ✨ 智能工作流编排和执行
- 🔄 支持复杂的工作流逻辑（条件分支、循环、并行执行）
- 📊 实时监控和状态跟踪
- 🎯 可视化工作流设计器
- 🔐 完整的认证和授权系统
- 📝 丰富的日志记录和审计功能
- 🚀 高性能异步处理
- 📡 RESTful API 接口

## 快速开始

### 环境要求

- Python 3.10+
- 操作系统：macOS、Linux、Windows

### 安装步骤

1. **克隆项目**
   ```bash
   git clone <repository-url>
   cd intelligent-workflows
   ```

2. **创建虚拟环境**
   ```bash
   python3 -m venv venv
   source venv/bin/activate  # Linux/macOS
   # 或
   venv\\Scripts\\activate  # Windows
   ```

3. **安装依赖**
   ```bash
   pip install -r requirements.txt
   ```

4. **配置环境变量**
   ```bash
   cp .env.example .env
   # 编辑 .env 文件，根据需要修改配置
   ```

5. **启动应用**
   ```bash
   python -m app.main
   ```

   或使用 uvicorn：
   ```bash
   uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
   ```

6. **访问应用**
   - API 文档：http://127.0.0.1:8000/docs
   - 健康检查：http://127.0.0.1:8000/health
   - 系统信息：http://127.0.0.1:8000/api/v1/info

## 项目结构

```
intelligent-workflows/
├── app/                    # 应用核心代码
│   ├── __init__.py
│   ├── main.py            # FastAPI 应用入口
│   ├── config.py          # 配置管理
│   ├── api/               # API 路由
│   │   ├── __init__.py
│   │   └── routes/        # 路由模块
│   │       ├── __init__.py
│   │       └── health.py  # 健康检查路由
│   ├── core/              # 核心业务逻辑
│   │   └── __init__.py
│   ├── models/            # 数据模型
│   │   └── __init__.py
│   └── utils/             # 工具函数
│       └── __init__.py
├── tests/                 # 测试文件
│   └── __init__.py
├── workflows/             # 工作流配置文件
├── logs/                  # 日志文件目录
├── venv/                  # Python 虚拟环境
├── .env.example           # 环境变量配置模板
├── .env                   # 环境变量配置（本地）
├── requirements.txt       # 项目依赖
└── README.md             # 项目文档
```

## 开发指南

### 环境配置

系统使用基于 Pydantic 的分层配置管理：

- **DatabaseConfig**: 数据库连接配置
- **APIConfig**: API 服务器配置  
- **SecurityConfig**: 安全和认证配置
- **WorkflowConfig**: 工作流执行配置
- **LoggingConfig**: 日志系统配置

所有配置都可以通过环境变量覆盖，详细配置请参考 `.env.example` 文件。

### API 端点

#### 健康检查

- `GET /health` - 基础健康检查
- `GET /health/detailed` - 详细系统信息
- `GET /health/ready` - 就绪状态检查
- `GET /health/live` - 存活状态检查

#### 系统信息

- `GET /` - 应用基本信息
- `GET /api/v1/info` - 详细系统信息

### 开发工具

项目集成了以下开发工具：

```bash
# 代码格式化
black app/ tests/

# 代码风格检查
flake8 app/ tests/

# 导入排序
isort app/ tests/

# 类型检查
mypy app/

# 运行测试
pytest tests/
```

### 日志配置

系统使用 Loguru 进行日志管理，支持：

- 控制台彩色输出
- 文件日志轮转
- 结构化日志格式
- 多级别日志控制

日志配置可以通过环境变量进行调整：

```bash
LOG_LEVEL=DEBUG
LOG_FILE=logs/app.log
```

## 部署

### 开发环境

```bash
# 启动开发服务器
python -m app.main

# 或使用热重载
uvicorn app.main:app --reload
```

### 生产环境

1. **更新环境配置**
   ```bash
   ENVIRONMENT=production
   DEBUG=false
   SECURITY_SECRET_KEY=your-secure-secret-key
   ```

2. **使用 Gunicorn 部署**
   ```bash
   pip install gunicorn
   gunicorn app.main:app -w 4 -k uvicorn.workers.UvicornWorker
   ```

3. **使用 Docker 部署**
   ```bash
   # Dockerfile 即将提供
   docker build -t intelligent-workflows .
   docker run -p 8000:8000 intelligent-workflows
   ```

## 技术栈

### 后端框架
- **FastAPI** - 现代、快速的 Web 框架
- **Pydantic** - 数据验证和序列化
- **SQLAlchemy** - ORM 和数据库抽象层
- **Alembic** - 数据库迁移工具

### 开发工具
- **Uvicorn** - ASGI 服务器
- **Loguru** - 现代 Python 日志库
- **Pytest** - 测试框架
- **Black** - 代码格式化
- **MyPy** - 静态类型检查

### 监控工具
- **psutil** - 系统资源监控

## 贡献指南

1. Fork 本项目
2. 创建特性分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 打开 Pull Request

## 许可证

本项目采用 MIT 许可证 - 详细信息请查看 [LICENSE](LICENSE) 文件。

## 联系方式

如有问题或建议，请提交 Issue 或联系项目维护者。

---

**注意**：这是项目的初始版本，更多功能正在开发中。欢迎贡献代码和提出建议！