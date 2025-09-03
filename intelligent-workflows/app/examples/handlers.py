# -*- coding: utf-8 -*-
"""
示例工作流处理函数

提供简单工作流示例中使用的各种处理函数，
用于演示工作流引擎的基本功能。
"""

import asyncio
import json
import time
import random
from datetime import datetime
from typing import Dict, Any, List
import logging

logger = logging.getLogger(__name__)


async def prepare_data_handler(context: Dict[str, Any]) -> Dict[str, Any]:
    """数据准备处理函数
    
    模拟数据准备过程，生成示例数据用于后续处理
    
    Args:
        context: 执行上下文，包含节点参数和全局数据
        
    Returns:
        Dict[str, Any]: 处理结果，包含准备好的数据
    """
    logger.info("开始执行数据准备任务")
    
    # 获取参数
    parameters = context.get('parameters', {})
    data_source = parameters.get('data_source', 'local')
    format_type = parameters.get('format', 'json')
    
    # 模拟数据准备过程
    await asyncio.sleep(0.5)  # 模拟IO操作
    
    # 生成示例数据
    sample_data = []
    for i in range(10):
        sample_data.append({
            'id': i + 1,
            'name': f'Item_{i+1}',
            'value': random.randint(1, 100),
            'category': random.choice(['A', 'B', 'C']),
            'timestamp': datetime.now().isoformat()
        })
    
    result = {
        'status': 'success',
        'message': f'数据准备完成，生成了 {len(sample_data)} 条记录',
        'data': sample_data,
        'format': format_type,
        'source': data_source,
        'count': len(sample_data),
        'processed_at': datetime.now().isoformat()
    }
    
    logger.info(f"数据准备任务完成，生成 {len(sample_data)} 条数据")
    return result


async def process_data_handler(context: Dict[str, Any]) -> Dict[str, Any]:
    """数据处理处理函数
    
    处理从数据准备阶段获得的数据，
    执行转换、过滤、聚合等操作
    
    Args:
        context: 执行上下文
        
    Returns:
        Dict[str, Any]: 处理结果
    """
    logger.info("开始执行数据处理任务")
    
    # 获取参数
    parameters = context.get('parameters', {})
    algorithm = parameters.get('algorithm', 'standard')
    batch_size = parameters.get('batch_size', 100)
    
    # 获取上游数据（从prepare_data节点）
    prepare_data_output = context.get('prepare_data_output', {})
    input_data = prepare_data_output.get('data', [])
    
    if not input_data:
        logger.warning("没有收到输入数据，使用默认数据")
        input_data = [{'id': 1, 'value': 50, 'category': 'A'}]
    
    # 模拟数据处理
    await asyncio.sleep(1.0)  # 模拟计算密集型操作
    
    processed_data = []
    total_value = 0
    category_counts = {}
    
    for item in input_data:
        # 数据处理逻辑
        processed_item = {
            'id': item['id'],
            'original_value': item['value'],
            'processed_value': item['value'] * 1.1,  # 简单的数值处理
            'category': item['category'],
            'processing_algorithm': algorithm
        }
        
        processed_data.append(processed_item)
        total_value += processed_item['processed_value']
        
        # 统计分类信息
        category = item['category']
        category_counts[category] = category_counts.get(category, 0) + 1
    
    # 计算统计信息
    avg_value = total_value / len(processed_data) if processed_data else 0
    
    result = {
        'status': 'success',
        'message': f'数据处理完成，处理了 {len(processed_data)} 条记录',
        'data': processed_data,
        'statistics': {
            'total_count': len(processed_data),
            'total_value': total_value,
            'average_value': avg_value,
            'category_counts': category_counts
        },
        'algorithm': algorithm,
        'batch_size': batch_size,
        'processed_at': datetime.now().isoformat()
    }
    
    logger.info(f"数据处理任务完成，处理 {len(processed_data)} 条数据，平均值: {avg_value:.2f}")
    return result


async def save_result_handler(context: Dict[str, Any]) -> Dict[str, Any]:
    """保存结果处理函数
    
    将处理成功的结果保存到指定位置
    
    Args:
        context: 执行上下文
        
    Returns:
        Dict[str, Any]: 保存结果
    """
    logger.info("开始执行结果保存任务")
    
    # 获取参数
    parameters = context.get('parameters', {})
    output_format = parameters.get('output_format', 'json')
    backup = parameters.get('backup', False)
    
    # 获取处理结果
    process_data_output = context.get('process_data_output', {})
    data_to_save = process_data_output.get('data', [])
    statistics = process_data_output.get('statistics', {})
    
    # 模拟保存操作
    await asyncio.sleep(0.3)
    
    # 生成保存路径（模拟）
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    file_path = f"results/processed_data_{timestamp}.{output_format}"
    backup_path = f"backups/processed_data_{timestamp}_backup.{output_format}" if backup else None
    
    result = {
        'status': 'success',
        'message': f'结果保存完成，保存了 {len(data_to_save)} 条记录',
        'file_path': file_path,
        'backup_path': backup_path,
        'format': output_format,
        'saved_count': len(data_to_save),
        'statistics': statistics,
        'saved_at': datetime.now().isoformat()
    }
    
    logger.info(f"结果保存任务完成，文件: {file_path}")
    return result


async def error_handler(context: Dict[str, Any]) -> Dict[str, Any]:
    """错误处理处理函数
    
    处理工作流执行过程中的错误情况，
    包括记录日志、发送通知、生成报告等
    
    Args:
        context: 执行上下文
        
    Returns:
        Dict[str, Any]: 错误处理结果
    """
    logger.info("开始执行错误处理任务")
    
    # 获取参数
    parameters = context.get('parameters', {})
    notify_admin = parameters.get('notify_admin', False)
    create_report = parameters.get('create_report', False)
    
    # 获取全局数据，检查可能的错误信息
    global_data = context.get('global_data', {})
    execution_id = context.get('execution_id', 'unknown')
    
    # 模拟错误处理
    await asyncio.sleep(0.2)
    
    error_details = {
        'error_type': 'processing_failed',
        'error_message': '数据处理未满足成功条件',
        'execution_id': execution_id,
        'occurred_at': datetime.now().isoformat()
    }
    
    actions_taken = []
    
    # 记录错误
    actions_taken.append('记录错误信息到日志')
    logger.error(f"工作流执行失败: {error_details}")
    
    # 发送通知
    if notify_admin:
        actions_taken.append('发送管理员通知')
        logger.info("已发送管理员通知（模拟）")
    
    # 生成报告
    if create_report:
        actions_taken.append('生成错误报告')
        report_path = f"reports/error_report_{execution_id}.json"
        logger.info(f"已生成错误报告: {report_path}（模拟）")
    
    result = {
        'status': 'handled',
        'message': '错误处理完成',
        'error_details': error_details,
        'actions_taken': actions_taken,
        'handled_at': datetime.now().isoformat()
    }
    
    logger.info("错误处理任务完成")
    return result


async def cleanup_handler(context: Dict[str, Any]) -> Dict[str, Any]:
    """资源清理处理函数
    
    清理工作流执行过程中产生的临时资源，
    包括临时文件、缓存数据等
    
    Args:
        context: 执行上下文
        
    Returns:
        Dict[str, Any]: 清理结果
    """
    logger.info("开始执行资源清理任务")
    
    # 获取参数
    parameters = context.get('parameters', {})
    clean_temp = parameters.get('clean_temp', True)
    clean_cache = parameters.get('clean_cache', True)
    
    # 模拟清理操作
    await asyncio.sleep(0.2)
    
    cleaned_items = []
    
    if clean_temp:
        # 模拟清理临时文件
        temp_files = ['temp_data_1.json', 'temp_data_2.json', 'temp_processing.log']
        cleaned_items.extend([f'临时文件: {f}' for f in temp_files])
        logger.debug(f"清理临时文件: {temp_files}")
    
    if clean_cache:
        # 模拟清理缓存
        cache_keys = ['process_cache_key1', 'process_cache_key2']
        cleaned_items.extend([f'缓存: {k}' for k in cache_keys])
        logger.debug(f"清理缓存: {cache_keys}")
    
    result = {
        'status': 'success',
        'message': f'资源清理完成，清理了 {len(cleaned_items)} 项',
        'cleaned_items': cleaned_items,
        'temp_cleaned': clean_temp,
        'cache_cleaned': clean_cache,
        'cleaned_at': datetime.now().isoformat()
    }
    
    logger.info(f"资源清理任务完成，清理 {len(cleaned_items)} 项")
    return result


