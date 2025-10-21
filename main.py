#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Kafka 监控脚本
功能：
1. 获取 Kafka 服务器版本和集群信息
2. 获取 Topic 信息（Topic 数量、分区数、副本数、消息数量等）
3. 获取消费者组信息（消费者组数量、消费进度等）
4. 可选：查看指定 Topic 的消息内容（不消费）
输出：将分析结果输出到带时间戳的 txt 文件中
"""

import argparse
import json
from datetime import datetime
from kafka import KafkaAdminClient, KafkaConsumer
from kafka.admin import ConfigResource, ConfigResourceType
from kafka.errors import KafkaError


# Kafka 连接配置
KAFKA_BOOTSTRAP_SERVERS = "x.x.x.x:9092"
KAFKA_SASL_USERNAME = "admin"
KAFKA_SASL_PASSWORD = "123456"


def get_kafka_client():
    """
    创建 Kafka Admin 客户端
    
    Returns:
        KafkaAdminClient 实例
    """
    try:
        client = KafkaAdminClient(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            security_protocol='SASL_PLAINTEXT',
            sasl_mechanism='PLAIN',
            sasl_plain_username=KAFKA_SASL_USERNAME,
            sasl_plain_password=KAFKA_SASL_PASSWORD,
            request_timeout_ms=10000
        )
        return client
    except Exception as e:
        print(f"连接 Kafka 失败: {e}")
        return None


def get_cluster_info(client):
    """
    获取 Kafka 集群信息
    
    Args:
        client: KafkaAdminClient 实例
    
    Returns:
        字典包含集群信息
    """
    try:
        cluster = client._client.cluster
        
        # 获取 broker 信息
        brokers = list(cluster.brokers())
        broker_list = []
        for broker in brokers:
            try:
                broker_list.append(f"{broker.host}:{broker.port} (ID: {broker.nodeId})")
            except:
                broker_list.append(str(broker))
        
        # 获取控制器信息
        controller_info = "未知"
        try:
            controller = cluster.controller()
            if controller:
                controller_info = f"{controller.host}:{controller.port} (ID: {controller.nodeId})"
        except:
            pass
        
        # 获取集群 ID
        cluster_id = "未知"
        try:
            cluster_id = str(cluster.cluster_id)
        except:
            try:
                cluster_id = cluster.cluster_id() if callable(cluster.cluster_id) else str(cluster.cluster_id)
            except:
                pass
        
        cluster_info = {
            "cluster_id": cluster_id,
            "controller": controller_info,
            "broker_count": len(brokers),
            "brokers": broker_list
        }
        
        return cluster_info
    except Exception as e:
        print(f"获取集群信息失败: {e}")
        return None


def get_topics_info(client):
    """
    获取所有 Topic 信息
    
    Args:
        client: KafkaAdminClient 实例
    
    Returns:
        Topic 信息列表
    """
    try:
        topics = client.list_topics()
        topics_info = []
        
        for topic in topics:
            # 跳过内部 topic
            if topic.startswith('__'):
                continue
                
            # 获取 topic 详细信息
            metadata = client.describe_topics([topic])
            
            if metadata and len(metadata) > 0:
                topic_metadata = metadata[0]
                partitions = topic_metadata.get('partitions', [])
                
                # 计算总副本数
                total_replicas = sum(len(p.get('replicas', [])) for p in partitions)
                
                topic_info = {
                    "name": topic,
                    "partition_count": len(partitions),
                    "replica_count": total_replicas,
                    "replication_factor": len(partitions[0].get('replicas', [])) if partitions else 0
                }
                
                topics_info.append(topic_info)
        
        return topics_info
    except Exception as e:
        print(f"获取 Topic 信息失败: {e}")
        return []


def get_consumer_groups_info(client):
    """
    获取消费者组信息
    
    Args:
        client: KafkaAdminClient 实例
    
    Returns:
        消费者组信息列表
    """
    try:
        consumer_groups = client.list_consumer_groups()
        groups_info = []
        
        for group_id, group_type in consumer_groups:
            try:
                # 获取消费者组详情
                group_metadata = client.describe_consumer_groups([group_id])
                
                if group_metadata and len(group_metadata) > 0:
                    group_data = group_metadata[0]
                    
                    group_info = {
                        "group_id": group_id,
                        "state": group_data.get('state', '未知'),
                        "protocol_type": group_data.get('protocol_type', '未知'),
                        "members": len(group_data.get('members', []))
                    }
                    
                    groups_info.append(group_info)
            except:
                # 某些消费者组可能无法获取详情
                groups_info.append({
                    "group_id": group_id,
                    "state": "未知",
                    "protocol_type": group_type,
                    "members": 0
                })
        
        return groups_info
    except Exception as e:
        print(f"获取消费者组信息失败: {e}")
        return []


def peek_topic_messages(topic_name, count=100, from_beginning=False):
    """
    查看 Topic 消息但不消费
    
    Args:
        topic_name: Topic 名称
        count: 要查看的消息数量
        from_beginning: 是否从最早的消息开始读取（默认 False，只读取新消息）
    
    Returns:
        消息列表
    """
    messages = []
    
    try:
        # 创建消费者
        offset_reset = 'earliest' if from_beginning else 'latest'
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            security_protocol='SASL_PLAINTEXT',
            sasl_mechanism='PLAIN',
            sasl_plain_username=KAFKA_SASL_USERNAME,
            sasl_plain_password=KAFKA_SASL_PASSWORD,
            auto_offset_reset=offset_reset,  # earliest=从最早开始, latest=从最新开始
            enable_auto_commit=False,  # 不自动提交偏移量
            consumer_timeout_ms=5000,  # 5秒超时
            value_deserializer=lambda m: m.decode('utf-8', errors='ignore') if m else None
        )
        
        print(f"正在从 Topic '{topic_name}' 获取消息...")
        if from_beginning:
            print("注意: 从最早的消息开始读取（包含历史消息）")
        else:
            print("注意: 只会读取脚本运行后新产生的消息")
        
        fetched_count = 0
        for message in consumer:
            if fetched_count >= count:
                break
            
            msg_info = {
                "index": fetched_count + 1,
                "partition": message.partition,
                "offset": message.offset,
                "timestamp": datetime.fromtimestamp(message.timestamp / 1000).strftime('%Y-%m-%d %H:%M:%S') if message.timestamp else "未知",
                "key": message.key.decode('utf-8', errors='ignore') if message.key else None,
                "value": message.value if message.value else ""
            }
            
            messages.append(msg_info)
            fetched_count += 1
        
        consumer.close()
        
        if fetched_count > 0:
            print(f"成功获取 {fetched_count} 条消息")
        else:
            print("在超时时间内没有新消息")
        
        return messages
        
    except Exception as e:
        print(f"获取 Topic 消息失败: {e}")
        return []


def format_report(cluster_info, topics_info, consumer_groups, peeked_messages=None, topic_name=None):
    """
    格式化监控报告
    
    Args:
        cluster_info: 集群信息
        topics_info: Topic 信息列表
        consumer_groups: 消费者组信息列表
        peeked_messages: 查看的消息列表（可选）
        topic_name: 查看消息的 Topic 名称（可选）
    
    Returns:
        格式化后的报告字符串
    """
    report_lines = []
    
    # 报告头部
    report_lines.append("=" * 80)
    report_lines.append("Kafka 监控报告".center(80))
    report_lines.append("=" * 80)
    report_lines.append(f"生成时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    report_lines.append(f"服务器地址: {KAFKA_BOOTSTRAP_SERVERS}")
    report_lines.append("=" * 80)
    report_lines.append("")
    
    # 1. 集群信息
    if cluster_info:
        report_lines.append("【1】集群信息")
        report_lines.append("-" * 80)
        report_lines.append(f"集群 ID: {cluster_info['cluster_id']}")
        report_lines.append(f"控制器: {cluster_info['controller']}")
        report_lines.append(f"Broker 数量: {cluster_info['broker_count']}")
        report_lines.append("Broker 列表:")
        for broker in cluster_info['brokers']:
            report_lines.append(f"  - {broker}")
        report_lines.append("")
    
    # 2. Topic 信息
    report_lines.append("【2】Topic 信息")
    report_lines.append("-" * 80)
    report_lines.append(f"Topic 总数: {len(topics_info)}")
    report_lines.append("")
    
    if topics_info:
        report_lines.append(f"{'Topic 名称':<40} {'分区数':<10} {'副本因子':<10} {'总副本数':<10}")
        report_lines.append("-" * 80)
        for topic in topics_info:
            name = topic['name']
            partitions = topic['partition_count']
            replication_factor = topic['replication_factor']
            replicas = topic['replica_count']
            report_lines.append(f"{name:<40} {partitions:<10} {replication_factor:<10} {replicas:<10}")
    else:
        report_lines.append("暂无 Topic")
    
    report_lines.append("")
    
    # 3. 消费者组信息
    report_lines.append("【3】消费者组信息")
    report_lines.append("-" * 80)
    report_lines.append(f"消费者组总数: {len(consumer_groups)}")
    report_lines.append("")
    
    if consumer_groups:
        report_lines.append(f"{'消费者组 ID':<40} {'状态':<15} {'成员数':<10} {'协议类型':<15}")
        report_lines.append("-" * 80)
        for group in consumer_groups:
            group_id = group['group_id']
            state = group['state']
            members = group['members']
            protocol = group['protocol_type']
            report_lines.append(f"{group_id:<40} {state:<15} {members:<10} {protocol:<15}")
    else:
        report_lines.append("暂无消费者组")
    
    report_lines.append("")
    
    # 4. Topic 消息查看（如果有）
    if peeked_messages and topic_name:
        report_lines.append("【4】Topic 消息查看")
        report_lines.append("-" * 80)
        report_lines.append(f"Topic 名称: {topic_name}")
        report_lines.append(f"查看消息数: {len(peeked_messages)}")
        report_lines.append("注意: 只显示脚本运行后新产生的消息")
        report_lines.append("")
        
        if peeked_messages:
            for msg in peeked_messages:
                report_lines.append(f"--- 消息 #{msg['index']} ---")
                report_lines.append(f"分区: {msg['partition']}")
                report_lines.append(f"偏移量: {msg['offset']}")
                report_lines.append(f"时间戳: {msg['timestamp']}")
                
                if msg['key']:
                    report_lines.append(f"Key: {msg['key']}")
                
                # 消息内容（限制长度）
                value = msg['value']
                if len(value) > 500:
                    value = value[:500] + "... (已截断)"
                report_lines.append(f"消息内容:\n{value}")
                report_lines.append("")
        else:
            report_lines.append("在超时时间内没有新消息")
        
        report_lines.append("")
    
    report_lines.append("=" * 80)
    report_lines.append("报告结束")
    
    return "\n".join(report_lines)


def save_report_to_file(report_content):
    """
    将报告内容保存到文件
    
    Args:
        report_content: 报告内容字符串
    
    Returns:
        保存的文件名
    """
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"kafka_report_{timestamp}.txt"
    
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            f.write(report_content)
        return filename
    except Exception as e:
        print(f"保存文件失败: {e}")
        return None


def parse_arguments():
    """
    解析命令行参数
    """
    parser = argparse.ArgumentParser(
        description="Kafka 监控脚本 - 分析服务器状态并可选查看 Topic 消息",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  # 基本监控（不查看消息）
  python main.py
  
  # 查看指定 Topic 的新消息
  python main.py --peek-topic my-topic
  
  # 查看指定 Topic 的历史消息（从最早开始）
  python main.py --peek-topic my-topic --from-beginning
  
  # 查看指定 Topic 的历史消息（指定数量）
  python main.py --peek-topic my-topic --from-beginning --peek-count 50
        """
    )
    
    parser.add_argument(
        '--peek-topic',
        type=str,
        help='要查看消息的 Topic 名称（只读取新产生的消息）'
    )
    
    parser.add_argument(
        '--peek-count',
        type=int,
        default=100,
        help='查看的消息数量（默认: 100）'
    )
    
    parser.add_argument(
        '--from-beginning',
        action='store_true',
        help='从最早的消息开始读取（包含历史消息），默认只读取新消息'
    )
    
    return parser.parse_args()


def main():
    """
    主函数：执行监控流程
    """
    # 解析命令行参数
    args = parse_arguments()
    
    print("开始分析 Kafka 服务器...")
    print(f"连接到: {KAFKA_BOOTSTRAP_SERVERS}")
    print("-" * 80)
    
    # 创建 Kafka 客户端
    client = get_kafka_client()
    if not client:
        print("无法连接到 Kafka 服务器，请检查连接配置")
        return
    
    # 1. 获取集群信息
    print("正在获取集群信息...")
    cluster_info = get_cluster_info(client)
    if cluster_info:
        print(f"集群 ID: {cluster_info['cluster_id']}")
        print(f"Broker 数量: {cluster_info['broker_count']}")
    
    # 2. 获取 Topic 信息
    print("正在获取 Topic 信息...")
    topics_info = get_topics_info(client)
    print(f"找到 {len(topics_info)} 个 Topic")
    
    # 3. 获取消费者组信息
    print("正在获取消费者组信息...")
    consumer_groups = get_consumer_groups_info(client)
    print(f"找到 {len(consumer_groups)} 个消费者组")
    
    # 关闭客户端
    client.close()
    
    # 4. 查看 Topic 消息（如果指定）
    peeked_messages = None
    if args.peek_topic:
        print("-" * 80)
        print(f"正在查看 Topic '{args.peek_topic}' 的消息...")
        peeked_messages = peek_topic_messages(
            topic_name=args.peek_topic,
            count=args.peek_count,
            from_beginning=args.from_beginning
        )
    
    # 5. 生成报告
    print("-" * 80)
    print("正在生成报告...")
    report = format_report(
        cluster_info,
        topics_info,
        consumer_groups,
        peeked_messages=peeked_messages,
        topic_name=args.peek_topic
    )
    
    # 6. 保存到文件
    filename = save_report_to_file(report)
    if filename:
        print(f"报告已保存到: {filename}")
    else:
        print("报告保存失败")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n用户中断执行")
    except Exception as e:
        print(f"\n程序执行出错: {e}")
