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
            
            print(f"\n🚨 信号 #{signal_count} | {datetime.now().strftime('%H:%M:%S')}")
            print(f"📊 符号: {signal_data.get('symbol', 'N/A')}")
            print(f"🎯 分数: {signal_data.get('score', 'N/A'):.6f}")
            print(f"📈 方向: {signal_data.get('direction', 'N/A')}")
            print(f"⚖️ 强度: {signal_data.get('strength', 'N/A')}")
            
            # 显示模型预测详情
            if 'predictions' in signal_data:
                print("🤖 模型预测:")
                for model_name, pred in signal_data['predictions'].items():
                    print(f"   {model_name}: {pred:.6f}")
            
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