# -*- coding: utf-8 -*-
"""
工作流配置文件解析器模块

此模块提供工作流配置文件的解析功能，支持：
- YAML格式配置文件解析
- JSON格式配置文件解析
- 配置验证和规范化
- 默认值处理
"""

import json
import yaml
from pathlib import Path
from typing import Dict, Any, List, Optional, Union
from dataclasses import dataclass, field
from enum import Enum
import logging

logger = logging.getLogger(__name__)


class NodeType(Enum):
    """节点类型枚举"""
    TASK = "task"           # 任务节点
    CONDITION = "condition" # 条件节点  
    PARALLEL = "parallel"   # 并行节点
    LOOP = "loop"          # 循环节点
    MERGE = "merge"        # 合并节点
    START = "start"        # 开始节点
    END = "end"           # 结束节点


@dataclass
class NodeConfig:
    """节点配置数据类"""
    id: str                                     # 节点ID
    name: str                                   # 节点名称
    type: NodeType                              # 节点类型
    description: Optional[str] = None           # 节点描述
    handler: Optional[str] = None               # 处理函数
    parameters: Dict[str, Any] = field(default_factory=dict)    # 节点参数
    conditions: Dict[str, Any] = field(default_factory=dict)    # 条件配置
    retry_config: Dict[str, Any] = field(default_factory=dict)  # 重试配置
    timeout: Optional[int] = None               # 超时时间（秒）
    depends_on: List[str] = field(default_factory=list)        # 依赖节点
    metadata: Dict[str, Any] = field(default_factory=dict)     # 元数据
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'NodeConfig':
        """从字典创建NodeConfig实例"""
        # 处理枚举类型
        if 'type' in data:
            data['type'] = NodeType(data['type'])
        
        return cls(**data)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        data = {}
        for key, value in self.__dict__.items():
            if isinstance(value, NodeType):
                data[key] = value.value
            else:
                data[key] = value
        return data


@dataclass  
class EdgeConfig:
    """边配置数据类"""
    from_node: str                              # 源节点ID
    to_node: str                                # 目标节点ID
    condition: Optional[str] = None             # 条件表达式
    parameters: Dict[str, Any] = field(default_factory=dict)    # 边参数
    metadata: Dict[str, Any] = field(default_factory=dict)     # 元数据
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'EdgeConfig':
        """从字典创建EdgeConfig实例"""
        return cls(**data)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        return self.__dict__.copy()


@dataclass
class WorkflowConfig:
    """工作流配置数据类"""
    id: str                                     # 工作流ID
    name: str                                   # 工作流名称
    version: str = "1.0.0"                     # 版本号
    description: Optional[str] = None           # 工作流描述
    nodes: List[NodeConfig] = field(default_factory=list)      # 节点列表
    edges: List[EdgeConfig] = field(default_factory=list)      # 边列表
    global_parameters: Dict[str, Any] = field(default_factory=dict)    # 全局参数
    retry_config: Dict[str, Any] = field(default_factory=dict) # 重试配置
    timeout: Optional[int] = None               # 全局超时时间
    metadata: Dict[str, Any] = field(default_factory=dict)     # 元数据
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> 'WorkflowConfig':
        """从字典创建WorkflowConfig实例"""
        # 处理节点列表
        if 'nodes' in data:
            data['nodes'] = [NodeConfig.from_dict(node) for node in data['nodes']]
        
        # 处理边列表
        if 'edges' in data:
            data['edges'] = [EdgeConfig.from_dict(edge) for edge in data['edges']]
        
        return cls(**data)
    
    def to_dict(self) -> Dict[str, Any]:
        """转换为字典格式"""
        data = {}
        for key, value in self.__dict__.items():
            if key == 'nodes':
                data[key] = [node.to_dict() for node in value]
            elif key == 'edges':
                data[key] = [edge.to_dict() for edge in value]
            else:
                data[key] = value
        return data
    
    def get_node(self, node_id: str) -> Optional[NodeConfig]:
        """根据ID获取节点配置"""
        for node in self.nodes:
            if node.id == node_id:
                return node
        return None
    
    def get_edges_from_node(self, node_id: str) -> List[EdgeConfig]:
        """获取从指定节点出发的所有边"""
        return [edge for edge in self.edges if edge.from_node == node_id]
    
    def get_edges_to_node(self, node_id: str) -> List[EdgeConfig]:
        """获取指向指定节点的所有边"""
        return [edge for edge in self.edges if edge.to_node == node_id]
    
    def validate(self) -> bool:
        """验证工作流配置的合法性"""
        errors = []
        
        # 检查基本字段
        if not self.id:
            errors.append("工作流ID不能为空")
        if not self.name:
            errors.append("工作流名称不能为空")
        
        # 检查节点
        node_ids = set()
        for node in self.nodes:
            if not node.id:
                errors.append("节点ID不能为空")
            elif node.id in node_ids:
                errors.append(f"重复的节点ID: {node.id}")
            else:
                node_ids.add(node.id)
        
        # 检查边
        for edge in self.edges:
            if not edge.from_node:
                errors.append("边的源节点不能为空")
            elif edge.from_node not in node_ids:
                errors.append(f"边的源节点不存在: {edge.from_node}")
            
            if not edge.to_node:
                errors.append("边的目标节点不能为空")
            elif edge.to_node not in node_ids:
                errors.append(f"边的目标节点不存在: {edge.to_node}")
        
        # 检查依赖关系
        for node in self.nodes:
            for dep in node.depends_on:
                if dep not in node_ids:
                    errors.append(f"节点 {node.id} 的依赖节点不存在: {dep}")
        
        if errors:
            for error in errors:
                logger.error(f"配置验证失败: {error}")
            return False
        
        logger.info("工作流配置验证通过")
        return True


class ConfigParser:
    """工作流配置文件解析器
    
    支持解析YAML和JSON格式的工作流配置文件，
    并提供配置验证和规范化功能。
    """
    
    @staticmethod
    def parse_file(file_path: Union[str, Path]) -> WorkflowConfig:
        """解析配置文件
        
        Args:
            file_path: 配置文件路径
            
        Returns:
            WorkflowConfig: 解析后的工作流配置
            
        Raises:
            FileNotFoundError: 文件不存在
            ValueError: 配置格式错误或解析失败
        """
        file_path = Path(file_path)
        
        if not file_path.exists():
            raise FileNotFoundError(f"配置文件不存在: {file_path}")
        
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                if file_path.suffix.lower() in ['.yaml', '.yml']:
                    data = yaml.safe_load(f)
                elif file_path.suffix.lower() == '.json':
                    data = json.load(f)
                else:
                    raise ValueError(f"不支持的配置文件格式: {file_path.suffix}")
            
            # 应用默认值
            data = ConfigParser._apply_defaults(data)
            
            # 创建配置对象
            config = WorkflowConfig.from_dict(data)
            
            # 验证配置
            if not config.validate():
                raise ValueError("配置验证失败")
            
            logger.info(f"配置文件解析成功: {file_path}")
            return config
        
        except Exception as e:
            logger.error(f"配置文件解析失败: {e}")
            raise ValueError(f"配置文件解析失败: {e}")
    
    @staticmethod
    def parse_dict(data: Dict[str, Any]) -> WorkflowConfig:
        """从字典解析配置
        
        Args:
            data: 配置数据字典
            
        Returns:
            WorkflowConfig: 解析后的工作流配置
            
        Raises:
            ValueError: 配置格式错误
        """
        try:
            # 应用默认值
            data = ConfigParser._apply_defaults(data)
            
            # 创建配置对象
            config = WorkflowConfig.from_dict(data)
            
            # 验证配置
            if not config.validate():
                raise ValueError("配置验证失败")
            
            logger.info("字典配置解析成功")
            return config
        
        except Exception as e:
            logger.error(f"字典配置解析失败: {e}")
            raise ValueError(f"字典配置解析失败: {e}")
    
    @staticmethod
    def _apply_defaults(data: Dict[str, Any]) -> Dict[str, Any]:
        """应用默认配置值
        
        Args:
            data: 原始配置数据
            
        Returns:
            Dict[str, Any]: 应用默认值后的配置数据
        """
        # 应用工作流级别的默认值
        defaults = {
            'version': '1.0.0',
            'nodes': [],
            'edges': [],
            'global_parameters': {},
            'retry_config': {
                'max_retries': 3,
                'retry_delay': 1,
                'backoff_factor': 2
            },
            'metadata': {}
        }
        
        for key, default_value in defaults.items():
            if key not in data:
                data[key] = default_value
        
        # 应用节点级别的默认值  
        node_defaults = {
            'description': None,
            'handler': None,
            'parameters': {},
            'conditions': {},
            'retry_config': {},
            'timeout': None,
            'depends_on': [],
            'metadata': {}
        }
        
        for node in data.get('nodes', []):
            for key, default_value in node_defaults.items():
                if key not in node:
                    node[key] = default_value
        
        # 应用边级别的默认值
        edge_defaults = {
            'condition': None,
            'parameters': {},
            'metadata': {}
        }
        
        for edge in data.get('edges', []):
            for key, default_value in edge_defaults.items():
                if key not in edge:
                    edge[key] = default_value
        
        return data
    
    @staticmethod
    def save_config(config: WorkflowConfig, file_path: Union[str, Path],
                   format: str = 'yaml') -> None:
        """保存配置到文件
        
        Args:
            config: 工作流配置
            file_path: 保存路径
            format: 文件格式，'yaml' 或 'json'
            
        Raises:
            ValueError: 不支持的格式
        """
        file_path = Path(file_path)
        file_path.parent.mkdir(parents=True, exist_ok=True)
        
        data = config.to_dict()
        
        try:
            with open(file_path, 'w', encoding='utf-8') as f:
                if format.lower() == 'yaml':
                    yaml.dump(data, f, default_flow_style=False, 
                            allow_unicode=True, indent=2)
                elif format.lower() == 'json':
                    json.dump(data, f, ensure_ascii=False, indent=2)
                else:
                    raise ValueError(f"不支持的格式: {format}")
            
            logger.info(f"配置文件保存成功: {file_path}")
        
        except Exception as e:
            logger.error(f"配置文件保存失败: {e}")
            raise
    
    @staticmethod
    def create_sample_config() -> WorkflowConfig:
        """创建示例配置
        
        Returns:
            WorkflowConfig: 示例工作流配置
        """
        return WorkflowConfig(
            id="sample_workflow",
            name="示例工作流",
            description="这是一个简单的线性工作流配置示例",
            nodes=[
                NodeConfig(
                    id="start",
                    name="开始",
                    type=NodeType.START,
                    description="工作流开始节点"
                ),
                NodeConfig(
                    id="task1",
                    name="任务1",
                    type=NodeType.TASK,
                    description="第一个任务节点",
                    parameters={"param1": "value1"},
                    timeout=300
                ),
                NodeConfig(
                    id="task2",
                    name="任务2",
                    type=NodeType.TASK,
                    description="第二个任务节点",
                    depends_on=["task1"],
                    parameters={"param2": "value2"}
                ),
                NodeConfig(
                    id="end",
                    name="结束",
                    type=NodeType.END,
                    description="工作流结束节点"
                )
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="task1"),
                EdgeConfig(from_node="task1", to_node="task2"),
                EdgeConfig(from_node="task2", to_node="end")
            ],
            global_parameters={
                "debug": False,
                "max_concurrent": 5
            }
        )