"""Message processing module"""
import asyncio


async def process_messages(queues):
    """Process messages from queues"""
    print("✓ Message processor ready")
    
    try:
        while True:
            # Process critical messages
            critical_queue = queues.get('critical')
            if critical_queue:
                # Simulate processing
                await asyncio.sleep(0.2)
                
            # Process high priority messages
            high_queue = queues.get('high')
            if high_queue:
                await asyncio.sleep(0.3)
                
            # Process medium priority messages
            medium_queue = queues.get('medium')
            if medium_queue:
                await asyncio.sleep(0.5)
                
            # Process low priority messages
            low_queue = queues.get('low')
            if low_queue:
                await asyncio.sleep(1.0)
                
            await asyncio.sleep(0.1)
            
    except KeyboardInterrupt:
        print("\n✓ Message processing stopped")
