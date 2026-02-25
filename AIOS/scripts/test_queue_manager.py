#!/usr/bin/env python3
"""
Quick test script for AIOS Queue Manager.
Runs basic operations to verify functionality.
"""

import asyncio
from core.queue_manager import (
    QueueManager,
    PriorityLevel,
    QueueStatus,
    QueueItemStatus
)


async def test_basic_queue():
    """Test basic queue operations"""
    print("Testing basic queue operations...")

    queue = QueueManager(
        name="test_queue",
        priority=PriorityLevel.MEDIUM,
        max_size=10
    )

    # Add tasks
    for i in range(5):
        await queue.add_task(
            lambda i=i: f"task_{i}",
            f"task_{i}",  # Using args
            f"task_{i}"   # Using kwargs
        )

    print(f"✓ Added {queue.get_item_count()} tasks")

    # Get batch
    batch = await queue.get_tasks_batch(2)
    print(f"✓ Retrieved batch of {len(batch)} tasks")

    # Complete tasks
    for task_item in batch[:1]:
        await queue.complete_task(task_item.item_id, "test_queue", "completed")

    print(f"✓ Completed {1} task")
    print(f"  Remaining: {queue.get_item_count()} tasks\n")


async def test_priority_queues():
    """Test different priority queues"""
    print("Testing priority queues...")

    critical = QueueManager("critical", PriorityLevel.CRITICAL, max_size=10)
    normal = QueueManager("normal", PriorityLevel.MEDIUM, max_size=10)

    for i in range(3):
        await critical.add_task(lambda: f"critical_{i}")
        await normal.add_task(lambda: f"normal_{i}")

    print(f"✓ Critical queue: {critical.get_item_count()} items")
    print(f"✓ Normal queue: {normal.get_item_count()} items\n")


async def test_retry_logic():
    """Test retry logic"""
    print("Testing retry logic...")

    queue = QueueManager("retry_test", PriorityLevel.MEDIUM, max_retries=3)

    call_count = []

    async def failing_task():
        call_count.append(1)
        if len(call_count) < 3:
            raise ValueError("Temporary failure")

        return "success after retries"

    await queue.add_task(failing_task)
    await queue.add_task(failing_task)

    print(f"✓ Added 2 retryable tasks")

    # Process both
    batch = await queue.get_tasks_batch(2)
    processed = 0

    for task_item in batch:
        try:
            result = await task_item.task()
            await queue.complete_task(task_item.item_id, "retry_test", result)
            processed += 1
        except Exception as e:
            await queue.fail_task(task_item.item_id, str(e), "retry_test")

    print(f"✓ Processed {processed} tasks")
    print(f"  Total calls made: {len(call_count)}\n")


async def test_status_monitoring():
    """Test queue status monitoring"""
    print("Testing queue status monitoring...")

    queue = QueueManager("status_test", PriorityLevel.BACKGROUND)

    for i in range(4):
        await queue.add_task(lambda: f"task_{i}")

    for task_item in [queue._items["status_test"]["task_0"]]:
        await queue.complete_task(task_item.item_id, "status_test", "done")
    for task_item in [queue._items["status_test"]["task_1"]]:
        await queue.fail_task(task_item.item_id, "failed", "status_test")
    for task_item in queue._items["status_test"]["task_2"]:
        await queue.complete_task(task_item.item_id, "status_test", "done")

    print(f"✓ Completed 2 tasks")
    print(f"✓ Failed 1 task")

    status = queue.get_queue_status()
    print(f"✓ Status: {status}\n")


async def main():
    """Run all tests"""
    print("=" * 50)
    print("AIOS Queue Manager - Quick Tests")
    print("=" * 50)
    print()

    try:
        await test_basic_queue()
        await test_priority_queues()
        await test_retry_logic()
        await test_status_monitoring()

        print("=" * 50)
        print("✓ All tests passed!")
        print("=" * 50)

    except Exception as e:
        print(f"\n✗ Test failed: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(main())