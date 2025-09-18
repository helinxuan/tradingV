#!/usr/bin/env python3
"""
信号监控脚本 - 监控真实模型生成的信号
"""
import asyncio
import json
from datetime import datetime
from aiokafka import AIOKafkaConsumer
import structlog

logger = structlog.get_logger()

async def monitor_signals():
    """监控信号输出"""
    print("=" * 60)
    print("🔍 监控Qlib在线服务信号输出 (真实模型)")
    print("=" * 60)
    print(f"⏰ 开始时间: {datetime.now()}")
    print("📡 监听topic: signals.dev.v1.momentum")
    print("🎯 期望看到: LightGBM + RandomForest 模型的真实信号")
    print("-" * 60)
    
    consumer = AIOKafkaConsumer(
        'signals.dev.v1.momentum',
        bootstrap_servers=['192.168.0.3:9092'],
        group_id='signal_monitor',
        auto_offset_reset='latest',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    
    try:
        await consumer.start()
        signal_count = 0
        
        async for message in consumer:
            signal_count += 1
            signal_data = message.value
            
            # 提取实际的信号数据（在payload字段中）
            actual_signal = signal_data.get('payload', signal_data)
            
            print(f"\n🚨 信号 #{signal_count} | {datetime.now().strftime('%H:%M:%S')}")
            print(f"📊 符号: {actual_signal.get('symbol', 'N/A')}")
            score = actual_signal.get('score', 'N/A')
            print(f"🎯 分数: {score:.6f}" if isinstance(score, (int, float)) else f"🎯 分数: {score}")
            # 适配Alpha158服务的字段名
            direction = actual_signal.get('signal_type') or actual_signal.get('direction', 'N/A')
            print(f"📈 方向: {direction}")
            strength = actual_signal.get('signal_strength', actual_signal.get('strength', 'N/A'))
            print(
                f"⚖️ 强度: {strength:.4f}"
                if isinstance(strength, (int, float))
                else f"⚖️ 强度: {strength}"
            )
            target_position = actual_signal.get('target_position')
            if target_position is not None:
                print(
                    f"🎯 目标仓位: {target_position:.4f}"
                    if isinstance(target_position, (int, float))
                    else f"🎯 目标仓位: {target_position}"
                )
            if 'strategy' in actual_signal:
                print(f"📌 策略: {actual_signal['strategy']}")
            
            # 显示Alpha158特有信息
            if 'model_version' in actual_signal:
                print(f"🤖 模型版本: {actual_signal['model_version']}")
            if 'feature_count' in actual_signal:
                print(f"📊 特征维度: {actual_signal['feature_count']}")
            if 'timestamp' in actual_signal:
                print(f"⏰ 时间戳: {actual_signal['timestamp']}")
            
            # 显示模型预测详情
            if 'predictions' in signal_data:
                print("🤖 模型预测:")
                for model_name, pred in signal_data['predictions'].items():
                    print(f"   {model_name}: {pred:.6f}" if isinstance(pred, (int, float)) else f"   {model_name}: {pred}")
            
            # 显示特征信息
            if 'features' in signal_data:
                features = signal_data['features']
                print("📈 关键特征:")
                print(f"   returns_1: {features.get('returns_1', 0):.4f}")
                print(f"   returns_5: {features.get('returns_5', 0):.4f}")
                print(f"   ma_ratio: {features.get('ma_ratio', 0):.4f}")
                print(f"   volume_ratio: {features.get('volume_ratio', 0):.4f}")
            
            print("-" * 40)
            
            # 每10个信号打印一次统计
            if signal_count % 10 == 0:
                print(f"\n📊 已接收 {signal_count} 个信号")
                
    except KeyboardInterrupt:
        print(f"\n⏹️ 监控停止，共接收 {signal_count} 个信号")
    except Exception as e:
        print(f"❌ 监控错误: {e}")
    finally:
        await consumer.stop()

if __name__ == "__main__":
    asyncio.run(monitor_signals())