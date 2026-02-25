#!/usr/bin/env python3
"""
Integration Example: Wire AIOS components together

This example demonstrates how the various AIOS components work together
through the DI Container.
"""

import asyncio
from core.di_container import DIContainer, get_container
from core.queue_manager import QueueManager, PriorityLevel
from core.scheduler import Scheduler
from core.retry_pattern import RetryService
from core.circuit_breaker import CircuitBreaker
from core.storage import StorageService


def setup_components():
    """Set up all AIOS components in the DI Container."""
    container = DIContainer()
    container.clear()

    print("=" * 60)
    print("AIOS Components Integration Setup")
    print("=" * 60)

    # 1. Storage Service (Singleton)
    print("✓ Registering StorageService...")
    container.registerSingleton('storage', StorageService())

    # 2. Queue Managers (Multiple queues for different priorities)
    print("✓ Registering QueueManagers...")
    container.registerSingleton('critical_queue', QueueManager(
        name='critical',
        priority=PriorityLevel.CRITICAL,
        max_size=100
    ))

    container.registerSingleton('high_priority_queue', QueueManager(
        name='high_priority',
        priority=PriorityLevel.HIGH,
        max_size=200
    ))

    container.registerSingleton('normal_queue', QueueManager(
        name='normal',
        priority=PriorityLevel.MEDIUM,
        max_size=500
    ))

    # 3. Scheduler (Singleton)
    print("✓ Registering Scheduler...")
    container.registerSingleton('scheduler', Scheduler())

    # 4. Circuit Breaker (Singleton)
    print("✓ Registering CircuitBreaker...")
    container.registerSingleton('circuit_breaker', CircuitBreaker(
        failure_threshold=3,
        success_threshold=2,
        timeout=30,
        recovery_timeout=60
    ))

    # 5. Retry Pattern (Singleton)
    print("✓ Registering RetryPattern...")
    container.registerSingleton('retry_service', RetryService(
        max_retries=3,
        backoff_factor=2
    ))

    print("\n" + "=" * 60)
    print("✓ All components registered successfully!")
    print("=" * 60)

    return container


async def demonstrate_queue_operations(container):
    """Demonstrate queue operations."""
    print("\n" + "=" * 60)
    print("Queue Operations Demo")
    print("=" * 60)

    critical_queue = container.resolve('critical_queue')
    normal_queue = container.resolve('normal_queue')

    print(f"\nCritical queue size: {critical_queue.get_item_count()}")
    print(f"Normal queue size: {normal_queue.get_item_count()}")

    print("\nAdding test tasks...")
    for i in range(5):
        await critical_queue.add_task(lambda i=i: f"critical_task_{i}", f"task_{i}", f"task_{i}")
        await normal_queue.add_task(lambda i=i: f"normal_task_{i}", f"task_{i}", f"task_{i}")

    print(f"Critical queue: {critical_queue.get_item_count()} tasks")
    print(f"Normal queue: {normal_queue.get_item_count()} tasks")

    batch = await critical_queue.get_tasks_batch(2)
    print(f"\nRetrieved batch of {len(batch)} critical tasks")

    # Complete tasks
    for task in batch[:1]:
        result = await task.task()
        await critical_queue.complete_task(task.item_id, 'critical', result)

    print(f"Critical queue: {critical_queue.get_item_count()} tasks remaining")


async def demonstrate_scheduler(container):
    """Demonstrate scheduler operations."""
    print("\n" + "=" * 60)
    print("Scheduler Demo")
    print("=" * 60)

    scheduler = container.resolve('scheduler')
    critical_queue = container.resolve('critical_queue')

    async def periodic_task():
        await asyncio.sleep(0.5)
        print(f"\n[Periodic Task] Executing at {asyncio.get_event_loop().time():.2f} seconds")

    print("\nScheduling periodic task...")
    await scheduler.schedule(
        'periodic',
        periodic_task,
        interval=2,
        repeat=-1  # Repeat indefinitely
    )
    print("✓ Scheduled with 2-second interval")

    # Schedule one-time task
    async def one_shot_task():
        print("\n[One-shot Task] Executing once")

    print("Scheduling one-shot task...")
    await scheduler.schedule(
        'one_shot',
        one_shot_task,
        interval=1,
        repeat=1
    )
    print("✓ Scheduled for execution soon")

    print("\nRunning scheduler for 3 seconds...")
    await asyncio.sleep(3)

    # Cancel periodic task
    await scheduler.cancel('periodic')
    print("✓ Cancelled periodic task")


async def demonstrate_circuit_breaker(container):
    """Demonstrate circuit breaker operations."""
    print("\n" + "=" * 60)
    print("Circuit Breaker Demo")
    print("=" * 60)

    circuit_breaker = container.resolve('circuit_breaker')

    print("\nSimulating 3 failures...")
    for i in range(3):
        try:
            circuit_breaker.execute('api_call', lambda: None)
        except Exception:
            pass

    state = circuit_breaker.get_state()
    print(f"State after failures: {state}")
    print(f"Is open: {circuit_breaker.is_open()}")

    print("\nSimulating 2 successes...")
    for i in range(2):
        circuit_breaker.execute('api_call', lambda: None)

    state = circuit_breaker.get_state()
    print(f"State after successes: {state}")
    print(f"Is open: {circuit_breaker.is_open()}")


async def demonstrate_retry_pattern(container):
    """Demonstrate retry pattern operations."""
    print("\n" + "=" * 60)
    print("Retry Pattern Demo")
    print("=" * 60)

    retry = container.resolve('retry_service')
    storage = container.resolve('storage')

    count = [0]

    async def failing_operation():
        count[0] += 1
        if count[0] < 2:
            raise ValueError("Temporary failure")
        return "Success after retry"

    print("\nExecuting operation with retry...")
    result = await retry.execute('test_op', failing_operation)
    print(f"✓ Result: {result}")
    print(f"  Attempts: {count[0]}")


async def showcase_component_interaction():
    """Showcase how components interact."""
    print("\n" + "=" * 60)
    print("Component Interaction Showcase")
    print("=" * 60)

    container = get_container()

    storage = container.resolve('storage')
    critical_queue = container.resolve('critical_queue')
    scheduler = container.resolve('scheduler')
    circuit_breaker = container.resolve('circuit_breaker')
    retry = container.resolve('retry_service')

    print("\n✓ Retrieved all components from DI Container:")
    print(f"  - StorageService: {storage}")
    print(f"  - Critical Queue: {critical_queue.name} (priority: {critical_queue.priority.value})")
    print(f"  - Scheduler: {scheduler}")
    print(f"  - CircuitBreaker: {circuit_breaker}")
    print(f"  - RetryService: {retry_service}")

    print("\n✓ Components are fully integrated and ready for use!")


async def main():
    """Run all integration demos."""
    print("\n🚀 AIOS Components Integration Demo\n")

    # Setup
    try:
        setup_components()
    except Exception as e:
        print(f"✗ Setup failed: {e}")
        return

    # Run demos
    try:
        await demonstrate_queue_operations(get_container())
        await demonstrate_scheduler(get_container())
        await demonstrate_circuit_breaker(get_container())
        await demonstrate_retry_pattern(get_container())
        await showcase_component_interaction()

        print("\n" + "=" * 60)
        print("🎉 All integration demos completed successfully!")
        print("=" * 60)

    except Exception as e:
        print(f"\n✗ Demo failed: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(main())