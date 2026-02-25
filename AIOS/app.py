import asyncio

from core.container import DefaultContainer
from core.scheduler import Scheduler
from core.periodic_cleanup import periodic_cleanup
from core.message_processor import process_messages


async def main():
    """Main application setup and execution"""
    print("=== AIOS Application Starting ===")

    container = DefaultContainer.create()

    scheduler = container.get('scheduler')
    queues = container.get('queues')

    await periodic_cleanup(scheduler)
    await process_messages(queues)

    try:
        print("\nApplication running... Press Ctrl+C to exit")
        while True:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        print("\nShutting down...")
        scheduler.stop()
        print("Goodbye!")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:
        print(f"Error: {e}")
        exit(1)
