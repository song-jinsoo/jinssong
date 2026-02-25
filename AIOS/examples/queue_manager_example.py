"""
Example demonstrating AIOS Queue Manager usage.

This example shows:
- Creating priority queues
- Adding and processing tasks
- Managing job lifecycle (add, complete, fail, retry)
- Batch processing
- Queue monitoring
"""

import asyncio
from core.queue_manager import (
    QueueManager,
    PriorityLevel,
    QueueStatus,
    QueueItemStatus
)


# Sample async tasks
async def process_order(order_id: str):
    """Example async task: process an order"""
    await asyncio.sleep(1)  # Simulate work
    print(f"✓ Processing order {order_id}")
    if order_id == "error-test":
        raise ValueError(f"Failed to process order {order_id}")
    return f"Order {order_id} processed successfully"


async def send_notification(user_id: str):
    """Example async task: send notification"""
    await asyncio.sleep(0.5)  # Simulate work
    print(f"✓ Notification sent to user {user_id}")
    return f"Notification sent to {user_id}"


async def generate_report(report_type: str):
    """Example async task: generate report"""
    await asyncio.sleep(1.5)  # Simulate work
    print(f"✓ Report {report_type} generated")
    return f"{report_type} report complete"


async def main():
    print("=" * 60)
    print("AIOS Queue Manager - Usage Examples")
    print("=" * 60)

    # Example 1: Creating queues with different priorities
    print("\n[1] Creating queues with priorities...")
    critical_queue = QueueManager(
        name="critical_orders",
        priority=PriorityLevel.CRITICAL,
        max_size=100,
        max_retries=5
    )

    high_queue = QueueManager(
        name="high_priority",
        priority=PriorityLevel.HIGH,
        max_size=1000,
        max_retries=3
    )

    background_queue = QueueManager(
        name="background_tasks",
        priority=PriorityLevel.BACKGROUND
    )

    print(f"✓ Critical queue: {critical_queue.name} (priority={critical_queue.priority.value})")
    print(f"✓ High queue: {high_queue.name} (priority={high_queue.priority.value})")
    print(f"✓ Background queue: {background_queue.name} (priority={background_queue.priority.value})")

    # Example 2: Adding tasks
    print("\n[2] Adding tasks to queues...")
    await critical_queue.add_task(process_order, "ORDER-001")
    await critical_queue.add_task(process_order, "ORDER-002")
    await high_queue.add_task(send_notification, "USER-123")
    await high_queue.add_task(generate_report, "sales_q1")
    await background_queue.add_task(send_notification, "USER-456")

    print(f"✓ Added tasks to critical queue")
    print(f"✓ Added tasks to high queue")
    print(f"✓ Added task to background queue")

    # Example 3: Processing tasks
    print("\n[3] Processing tasks from queues...")
    batch_size = 2
    for queue_name, queue in [("critical_orders", critical_queue), ("high_priority", high_queue)]:
        if queue_name == "critical_orders":
            queue_to_process = critical_queue
        else:
            queue_to_process = high_queue

        print(f"\n  Processing {batch_size} tasks from {queue_name}...")
        batch = await queue_to_process.get_tasks_batch(batch_size)

        for queue_item in batch:
            print(f"\n    Processing: {queue_item.item_id[:8]}...")
            try:
                result = await queue_item.task(*queue_item.task.__code__.co_varnames[:queue_item.task.__code__.co_argcount])
                print(f"    ✓ Success: {result}")
                await queue_to_process.complete_task(
                    queue_item.item_id,
                    queue_name,
                    result
                )
            except Exception as e:
                print(f"    ✗ Failed: {str(e)}")
                await queue_to_process.fail_task(
                    queue_item.item_id,
                    str(e),
                    queue_name
                )

    # Example 4: Queue status monitoring
    print("\n[4] Queue status monitoring...")
    print(f"  Critical queue status: {critical_queue.name} (items={critical_queue.get_item_count()})")
    print(f"  High queue status: {high_queue.name} (items={high_queue.get_item_count()})")
    print(f"  Background queue status: {background_queue.name} (items={background_queue.get_item_count()})")

    # Example 5: Error handling and retry
    print("\n[5] Error handling and retry...")
    await critical_queue.add_task(process_order, "error-test")
    await critical_queue.add_task(process_order, "ORDER-003")

    # Process all tasks including the one that will fail
    batch = await critical_queue.get_tasks_batch(3)
    for i, queue_item in enumerate(batch):
        print(f"\n  Processing batch item {i+1}...")
        try:
            result = await queue_item.task()
            print(f"    ✓ Success: {result}")
            await critical_queue.complete_task(queue_item.item_id, "critical_orders", result)
        except Exception as e:
            print(f"    ✗ Failed with {queue_item.retry_count}/{critical_queue._max_retries}: {str(e)}")
            await critical_queue.fail_task(queue_item.item_id, str(e), "critical_orders")

    print(f"\n  Critical queue retry tracking: {critical_queue.get_item_count()} items remaining")
    pending_retries = sum(
        1
        for item in critical_queue._items["critical_orders"].values()
        if item.status == QueueItemStatus.RETRYING
    )
    failed_items = sum(
        1
        for item in critical_queue._items["critical_orders"].values()
        if item.status == QueueItemStatus.FAILED
    )
    print(f"    - Retrying: {pending_retries} items")
    print(f"    - Failed: {failed_items} items")

    # Example 6: Queue context manager
    print("\n[6] Using async context manager...")
    async with QueueManager(name="temp_queue") as temp_queue:
        await temp_queue.add_task(send_notification, "USER-context")
        batch = await temp_queue.get_tasks_batch(1)
        if batch:
            await temp_queue.complete_task(batch[0].item_id)

    print(f"  ✓ Queue automatically cleaned up after context exit")

    print("\n" + "=" * 60)
    print("Examples completed!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())