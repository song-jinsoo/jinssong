"""Periodic task cleanup"""
import time


async def periodic_cleanup(scheduler):
    """Schedule periodic cleanup tasks"""
    scheduler.add_task(cleanup_task, interval_seconds=60)
    print("✓ Periodic cleanup task scheduled")


async def cleanup_task():
    """Cleanup task that runs periodically"""
    print("🔵 Running periodic cleanup task...")
    await asyncio.sleep(0.5)
    print("✓ Cleanup task completed")
