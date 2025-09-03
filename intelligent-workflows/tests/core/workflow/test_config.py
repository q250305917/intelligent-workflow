# -*- coding: utf-8 -*-
"""
工作流配置解析器测试模块

测试ConfigParser类的各种功能，包括：
- YAML/JSON文件解析
- 配置验证
- 默认值处理
- 错误处理
"""

import pytest
import tempfile
import json
import yaml
from pathlib import Path
from typing import Dict, Any

from app.core.workflow.config import (
    ConfigParser, WorkflowConfig, NodeConfig, EdgeConfig,
    NodeType
)


class TestConfigParser:
    """配置解析器测试类"""
    
    def setup_method(self):
        """测试前的准备工作"""
        self.temp_dir = Path(tempfile.mkdtemp())
    
    def teardown_method(self):
        """测试后的清理工作"""
        # 清理临时文件
        if self.temp_dir.exists():
            for file in self.temp_dir.rglob('*'):
                if file.is_file():
                    file.unlink()
            self.temp_dir.rmdir()
    
    def create_sample_config_dict(self) -> Dict[str, Any]:
        """创建示例配置字典"""
        return {
            "id": "test_workflow",
            "name": "测试工作流",
            "version": "1.0.0",
            "description": "这是一个测试工作流",
            "nodes": [
                {
                    "id": "start",
                    "name": "开始",
                    "type": "start"
                },
                {
                    "id": "task1",
                    "name": "任务1",
                    "type": "task",
                    "handler": "test.handler1",
                    "parameters": {"param1": "value1"}
                },
                {
                    "id": "end",
                    "name": "结束",
                    "type": "end"
                }
            ],
            "edges": [
                {
                    "from_node": "start",
                    "to_node": "task1"
                },
                {
                    "from_node": "task1",
                    "to_node": "end"
                }
            ]
        }
    
    def test_parse_yaml_file(self):
        """测试YAML文件解析"""
        # 创建临时YAML文件
        yaml_file = self.temp_dir / "test_workflow.yaml"
        config_data = self.create_sample_config_dict()
        
        with open(yaml_file, 'w', encoding='utf-8') as f:
            yaml.dump(config_data, f, default_flow_style=False, allow_unicode=True)
        
        # 解析配置
        config = ConfigParser.parse_file(yaml_file)
        
        # 验证结果
        assert config.id == "test_workflow"
        assert config.name == "测试工作流"
        assert len(config.nodes) == 3
        assert len(config.edges) == 2
        
        # 验证节点
        start_node = config.get_node("start")
        assert start_node is not None
        assert start_node.type == NodeType.START
        
        task_node = config.get_node("task1")
        assert task_node is not None
        assert task_node.type == NodeType.TASK
        assert task_node.handler == "test.handler1"
        assert task_node.parameters["param1"] == "value1"
    
    def test_parse_json_file(self):
        """测试JSON文件解析"""
        # 创建临时JSON文件
        json_file = self.temp_dir / "test_workflow.json"
        config_data = self.create_sample_config_dict()
        
        with open(json_file, 'w', encoding='utf-8') as f:
            json.dump(config_data, f, ensure_ascii=False, indent=2)
        
        # 解析配置
        config = ConfigParser.parse_file(json_file)
        
        # 验证结果
        assert config.id == "test_workflow"
        assert config.name == "测试工作流"
        assert len(config.nodes) == 3
        assert len(config.edges) == 2
    
    def test_parse_dict(self):
        """测试字典解析"""
        config_data = self.create_sample_config_dict()
        
        # 解析配置
        config = ConfigParser.parse_dict(config_data)
        
        # 验证结果
        assert config.id == "test_workflow"
        assert config.name == "测试工作流"
        assert len(config.nodes) == 3
        assert len(config.edges) == 2
    
    def test_apply_defaults(self):
        """测试默认值应用"""
        minimal_config = {
            "id": "minimal",
            "name": "最小配置"
        }
        
        config = ConfigParser.parse_dict(minimal_config)
        
        # 验证默认值
        assert config.version == "1.0.0"
        assert config.nodes == []
        assert config.edges == []
        assert config.global_parameters == {}
        assert "max_retries" in config.retry_config
        assert config.retry_config["max_retries"] == 3
    
    def test_file_not_found(self):
        """测试文件不存在的情况"""
        non_existent_file = self.temp_dir / "non_existent.yaml"
        
        with pytest.raises(FileNotFoundError):
            ConfigParser.parse_file(non_existent_file)
    
    def test_unsupported_format(self):
        """测试不支持的文件格式"""
        txt_file = self.temp_dir / "config.txt"
        txt_file.write_text("some content")
        
        with pytest.raises(ValueError, match="不支持的配置文件格式"):
            ConfigParser.parse_file(txt_file)
    
    def test_invalid_yaml(self):
        """测试无效的YAML格式"""
        yaml_file = self.temp_dir / "invalid.yaml"
        yaml_file.write_text("invalid: yaml: content: [")
        
        with pytest.raises(ValueError, match="配置文件解析失败"):
            ConfigParser.parse_file(yaml_file)
    
    def test_validation_failure(self):
        """测试配置验证失败"""
        invalid_config = {
            "id": "",  # 空ID应该导致验证失败
            "name": "测试"
        }
        
        with pytest.raises(ValueError, match="配置验证失败"):
            ConfigParser.parse_dict(invalid_config)
    
    def test_save_yaml_config(self):
        """测试保存YAML配置"""
        config_data = self.create_sample_config_dict()
        config = ConfigParser.parse_dict(config_data)
        
        save_path = self.temp_dir / "saved_config.yaml"
        ConfigParser.save_config(config, save_path, format='yaml')
        
        # 验证文件存在
        assert save_path.exists()
        
        # 重新加载并验证
        reloaded_config = ConfigParser.parse_file(save_path)
        assert reloaded_config.id == config.id
        assert reloaded_config.name == config.name
        assert len(reloaded_config.nodes) == len(config.nodes)
    
    def test_save_json_config(self):
        """测试保存JSON配置"""
        config_data = self.create_sample_config_dict()
        config = ConfigParser.parse_dict(config_data)
        
        save_path = self.temp_dir / "saved_config.json"
        ConfigParser.save_config(config, save_path, format='json')
        
        # 验证文件存在
        assert save_path.exists()
        
        # 重新加载并验证
        reloaded_config = ConfigParser.parse_file(save_path)
        assert reloaded_config.id == config.id
        assert reloaded_config.name == config.name
    
    def test_create_sample_config(self):
        """测试创建示例配置"""
        config = ConfigParser.create_sample_config()
        
        # 验证示例配置的基本属性
        assert config.id == "sample_workflow"
        assert config.name == "示例工作流"
        assert len(config.nodes) > 0
        assert len(config.edges) > 0
        
        # 验证配置有效性
        assert config.validate()


class TestWorkflowConfig:
    """工作流配置测试类"""
    
    def test_get_node(self):
        """测试获取节点"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            nodes=[
                NodeConfig(id="node1", name="节点1", type=NodeType.TASK),
                NodeConfig(id="node2", name="节点2", type=NodeType.CONDITION)
            ]
        )
        
        # 测试存在的节点
        node1 = config.get_node("node1")
        assert node1 is not None
        assert node1.id == "node1"
        assert node1.type == NodeType.TASK
        
        # 测试不存在的节点
        non_existent = config.get_node("non_existent")
        assert non_existent is None
    
    def test_get_edges_from_node(self):
        """测试获取从节点出发的边"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            edges=[
                EdgeConfig(from_node="node1", to_node="node2"),
                EdgeConfig(from_node="node1", to_node="node3"),
                EdgeConfig(from_node="node2", to_node="node3")
            ]
        )
        
        # 获取从node1出发的边
        edges_from_node1 = config.get_edges_from_node("node1")
        assert len(edges_from_node1) == 2
        assert all(edge.from_node == "node1" for edge in edges_from_node1)
        
        # 获取从node2出发的边
        edges_from_node2 = config.get_edges_from_node("node2")
        assert len(edges_from_node2) == 1
        
        # 获取从不存在节点出发的边
        edges_from_none = config.get_edges_from_node("non_existent")
        assert len(edges_from_none) == 0
    
    def test_get_edges_to_node(self):
        """测试获取指向节点的边"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            edges=[
                EdgeConfig(from_node="node1", to_node="node3"),
                EdgeConfig(from_node="node2", to_node="node3"),
                EdgeConfig(from_node="node3", to_node="node4")
            ]
        )
        
        # 获取指向node3的边
        edges_to_node3 = config.get_edges_to_node("node3")
        assert len(edges_to_node3) == 2
        assert all(edge.to_node == "node3" for edge in edges_to_node3)
        
        # 获取指向node4的边
        edges_to_node4 = config.get_edges_to_node("node4")
        assert len(edges_to_node4) == 1
    
    def test_validate_success(self):
        """测试成功的配置验证"""
        config = WorkflowConfig(
            id="valid_workflow",
            name="有效工作流",
            nodes=[
                NodeConfig(id="start", name="开始", type=NodeType.START),
                NodeConfig(id="task1", name="任务1", type=NodeType.TASK),
                NodeConfig(id="end", name="结束", type=NodeType.END)
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="task1"),
                EdgeConfig(from_node="task1", to_node="end")
            ]
        )
        
        assert config.validate()
    
    def test_validate_empty_id(self):
        """测试空ID验证失败"""
        config = WorkflowConfig(
            id="",  # 空ID
            name="测试工作流"
        )
        
        assert not config.validate()
    
    def test_validate_duplicate_node_ids(self):
        """测试重复节点ID验证失败"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            nodes=[
                NodeConfig(id="duplicate", name="节点1", type=NodeType.TASK),
                NodeConfig(id="duplicate", name="节点2", type=NodeType.TASK)  # 重复ID
            ]
        )
        
        assert not config.validate()
    
    def test_validate_invalid_edge(self):
        """测试无效边验证失败"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            nodes=[
                NodeConfig(id="node1", name="节点1", type=NodeType.TASK)
            ],
            edges=[
                EdgeConfig(from_node="node1", to_node="non_existent")  # 目标节点不存在
            ]
        )
        
        assert not config.validate()
    
    def test_validate_invalid_dependency(self):
        """测试无效依赖验证失败"""
        config = WorkflowConfig(
            id="test",
            name="测试",
            nodes=[
                NodeConfig(
                    id="node1", 
                    name="节点1", 
                    type=NodeType.TASK,
                    depends_on=["non_existent"]  # 依赖不存在的节点
                )
            ]
        )
        
        assert not config.validate()
    
    def test_to_dict_and_from_dict(self):
        """测试字典转换的往返一致性"""
        original_config = WorkflowConfig(
            id="test",
            name="测试",
            version="2.0.0",
            nodes=[
                NodeConfig(
                    id="task1",
                    name="任务1",
                    type=NodeType.TASK,
                    parameters={"key": "value"}
                )
            ],
            edges=[
                EdgeConfig(from_node="start", to_node="task1")
            ],
            global_parameters={"global": "param"}
        )
        
        # 转换为字典
        config_dict = original_config.to_dict()
        
        # 从字典重建
        rebuilt_config = WorkflowConfig.from_dict(config_dict)
        
        # 验证一致性
        assert rebuilt_config.id == original_config.id
        assert rebuilt_config.name == original_config.name
        assert rebuilt_config.version == original_config.version
        assert len(rebuilt_config.nodes) == len(original_config.nodes)
        assert len(rebuilt_config.edges) == len(original_config.edges)
        assert rebuilt_config.global_parameters == original_config.global_parameters