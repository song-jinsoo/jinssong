"""Queue manager module for message processing and job queues.

This module provides a robust queue management system with priority handling,
retry logic, and job lifecycle management.
"""

import asyncio
import logging
import uuid
from asyncio import Queue
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Callable, Dict, Optional, List, TypeVar, Generic

from .logger import setup_logger

logger = setup_logger(__name__)

T = TypeVar('T')


class QueueStatus(str, Enum):
    """Queue status enum"""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


class PriorityLevel(str, Enum):
    """Priority levels for queue items"""
    CRITICAL = "critical"  # Highest priority
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    BACKGROUND = "background"  # Lowest priority


class QueueItemStatus(str, Enum):
    """Queue item individual status"""
    QUEUED = "queued"
    DEQUEUED = "dequeued"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"
    RETRYING = "retrying"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class QueueMetadata:
    """Metadata about a queue"""
    queue_id: str
    name: str
    priority: PriorityLevel
    max_size: int = 1000000
    timeout_seconds: int = 3600  # 1 hour
    max_retries: int = 3
    retry_delay_seconds: int = 5


@dataclass
class QueueItem:
    """Represent a queued item"""
    item_id: str
    task: T
    metadata: QueueMetadata
    status: QueueItemStatus
    created_at: datetime
    updated_at: datetime
    processed_at: Optional[datetime] = None
    retry_count: int = 0
    error_message: Optional[str] = None
    result: Optional[Any] = None


class QueueException(Exception):
    """Exception thrown by queue operations"""
    pass


class QueueFullError(QueueException):
    """Exception when queue is full"""
    pass


class ItemNotFoundError(QueueException):
    """Exception when item not found in queue"""
    pass


class QueueManager:
    """Queue manager for processing and managing job queues

    Provides priority-based queuing, retry logic, job lifecycle management,
    and concurrent processing support.

    Example:
        >>> queue = QueueManager(name="task_queue", priority=PriorityLevel.HIGH)
        >>>
        >>> # Add item
        >>> item = await queue.add_task(my_task, params=[1, 2, 3])
        >>>
        >>> # Process items
        >>> async for queued_item in queue.process_batch(size=10):
        >>>     result = await queued_item.task(*queued_item.params, **queued_item.kwargs)
        >>>     await queue.complete(item_id)
    """

    def __init__(
        self,
        name: str,
        priority: PriorityLevel = PriorityLevel.MEDIUM,
        max_size: int = 1000000,
        timeout_seconds: int = 3600,
        max_retries: int = 3,
        retry_delay_seconds: int = 5,
        logger: Optional[logging.Logger] = None
    ):
        """
        Initialize queue manager

        Args:
            name: Queue name (unique identifier)
            priority: Priority level for this queue
            max_size: Maximum number of items in queue
            timeout_seconds: Maximum time before item is considered expired
            max_retries: Maximum number of retry attempts for failed items
            retry_delay_seconds: Delay between retry attempts
            logger: Optional custom logger
        """
        self._queues: Dict[str, asyncio.Queue] = {}
        self._metadata: Dict[str, QueueMetadata] = {}
        self._items: Dict[str, QueueItem] = {}
        self._processing: Dict[str, asyncio.Task] = {}
        self._name = name
        self._priority = priority
        self._max_size = max_size
        self._timeout_seconds = timeout_seconds
        self._max_retries = max_retries
        self._retry_delay = retry_delay_seconds
        self._logger = logger or setup_logger(__name__)

    @property
    def name(self) -> str:
        """Get queue name"""
        return self._name

    @property
    def priority(self) -> PriorityLevel:
        """Get queue priority"""
        return self._priority

    def create_queue(self, name: str) -> bool:
        """
        Create a new queue

        Args:
            name: Queue name

        Returns:
            True if queue was created, False if already exists
        """
        if name in self._queues:
            return False

        metadata = QueueMetadata(
            queue_id=name,
            name=name,
            priority=self._priority,
            max_size=self._max_size,
            timeout_seconds=self._timeout_seconds,
            max_retries=self._max_retries,
            retry_delay_seconds=self._retry_delay
        )

        self._metadata[name] = metadata
        self._queues[name] = Queue(maxsize=metadata.max_size)
        self._items[name] = {}

        self._logger.info(f"Queue created: {name} (priority={self._priority})")

        return True

    def delete_queue(self, name: str) -> bool:
        """
        Delete a queue and all its items

        Args:
            name: Queue name

        Returns:
            True if queue was deleted, False if queue doesn't exist
        """
        if name not in self._queues:
            return False

        self._logger.info(f"Deleting queue: {name}")

        # Cancel any running tasks
        if name in self._processing:
            for task in self._processing[name]:
                if not task.done():
                    task.cancel()
                    try:
                        asyncio.get_event_loop().run_until_complete(task)
                    except asyncio.CancelledError:
                        pass

        del self._queues[name]
        del self._metadata[name]
        del self._items[name]

        return True

    async def add_task(
        self,
        task: Callable[..., Any],
        *args,
        queue_name: Optional[str] = None,
        **kwargs
    ) -> QueueItem:
        """
        Add a task to the queue

        Args:
            task: Async callable function to execute
            *args: Arguments to pass to task
            queue_name: Optional target queue name (default: self._name)
            **kwargs: Keyword arguments to pass to task

        Returns:
            QueueItem with item ID

        Raises:
            QueueFullError: If queue is full
        """
        target_name = queue_name or self._name

        if target_name not in self._queues:
            self.create_queue(target_name)

        metadata = self._metadata[target_name]
        item_id = str(uuid.uuid4())

        # Create queue item
        item = QueueItem(
            item_id=item_id,
            task=task,
            metadata=metadata,
            status=QueueItemStatus.QUEUED,
            created_at=datetime.now(),
            updated_at=datetime.now()
        )

        # Add to queue
        try:
            await self._queues[target_name].put(asyncio.create_task(item.task(*args, **kwargs)))
            self._items[target_name][item_id] = item

            self._logger.debug(f"Task added to queue {target_name}: {item_id}")

        except asyncio.QueueFull:
            # Remove item if queue was full
            del self._items[target_name][item_id]
            raise QueueFullError(f"Queue {target_name} is full")

        except Exception as e:
            self._logger.error(f"Failed to add task: {e}")
            raise QueueException(f"Failed to add task: {e}")

        return item

    async def get_task(
        self,
        queue_name: Optional[str] = None,
        timeout: Optional[float] = None
    ) -> QueueItem:
        """
        Get a task from the queue

        Args:
            queue_name: Optional target queue name (default: self._name)
            timeout: Optional timeout in seconds

        Returns:
            QueueItem to process

        Raises:
            asyncio.TimeoutError: If timeout is exceeded
            asyncio.QueueEmpty: If queue is empty
        """
        target_name = queue_name or self._name

        if target_name not in self._queues:
            raise QueueException(f"Queue {target_name} does not exist")

        # Wait for item
        try:
            if timeout:
                queue, _ = await asyncio.wait_for(
                    self._queues[target_name].get(),
                    timeout=timeout
                )
            else:
                queue = await self._queues[target_name].get()

            item = queue

            # Get item ID
            item_id = str(uuid.uuid4())

            # Create queue item wrapper
            queue_item = QueueItem(
                item_id=item_id,
                task=item,
                metadata=self._metadata[target_name],
                status=QueueItemStatus.DEQUEUED,
                created_at=datetime.now(),
                updated_at=datetime.now()
            )

            self._items[target_name][item_id] = queue_item
            self._logger.debug(f"Task dequeued from queue {target_name}: {item_id}")

            return queue_item

        except asyncio.TimeoutError:
            raise asyncio.TimeoutError(f"Timeout while waiting for task in queue {target_name}")

        except asyncio.QueueEmpty:
            raise asyncio.QueueEmpty(f"Queue {target_name} is empty")

    async def complete_task(
        self,
        item_id: str,
        queue_name: Optional[str] = None,
        result: Any = None
    ) -> bool:
        """
        Mark task as completed

        Args:
            item_id: Item ID to mark as complete
            queue_name: Optional target queue name
            result: Optional result to store

        Returns:
            True if task was completed, False if not found

        Raises:
            ItemNotFoundError: If item not found in queue
        """
        target_name = queue_name or self._name

        if item_id not in self._items[target_name]:
            raise ItemNotFoundError(f"Item {item_id} not found in queue {target_name}")

        # Update item
        item = self._items[target_name][item_id]
        item.status = QueueItemStatus.DONE
        item.processed_at = datetime.now()
        item.result = result
        item.updated_at = datetime.now()

        return True

    async def fail_task(
        self,
        item_id: str,
        error_message: str,
        queue_name: Optional[str] = None
    ) -> bool:
        """
        Mark task as failed

        Args:
            item_id: Item ID to mark as failed
            error_message: Error message describing the failure
            queue_name: Optional target queue name

        Returns:
            True if task was flagged as failed, False if not found

        Raises:
            ItemNotFoundError: If item not found in queue
        """
        target_name = queue_name or self._name

        if item_id not in self._items[target_name]:
            raise ItemNotFoundError(f"Item {item_id} not found in queue {target_name}")

        # Update item
        item = self._items[target_name][item_id]

        if item.metadata.max_retries <= item.retry_count:
            item.status = QueueItemStatus.FAILED
            item.error_message = error_message
            item.retry_count = item.metadata.max_retries
        else:
            item.status = QueueItemStatus.RETRYING
            item.error_message = error_message
            item.retry_count += 1

        item.processed_at = datetime.now()
        item.updated_at = datetime.now()

        return True

    def _get_queue_item_by_id(
        self,
        item_id: str,
        queue_name: Optional[str] = None
    ) -> Optional[QueueItem]:
        """
        Get queue item by ID (does not change status)

        Args:
            item_id: Item ID
            queue_name: Optional target queue name

        Returns:
            QueueItem if found, None otherwise
        """
        target_name = queue_name or self._name

        if item_id not in self._items[target_name]:
            return None

        return self._items[target_name][item_id]

    def get_queue_item(
        self,
        item_id: str,
        queue_name: Optional[str] = None,
        return_queue_item=False
    ) -> Any:
        """
        Retrieve queue item (deprecated, use get_task instead)

        Args:
            item_id: Item ID
            queue_name: Optional target queue name
            return_queue_item: If True, return QueueItem object

        Returns:
            Task or QueueItem object
        """
        target_name = queue_name or self._name

        if target_name not in self._items:
            return None

        item = self._items[target_name].get(item_id)

        if item:
            # Mark as dequeued
            item.status = QueueItemStatus.DEQUEUED
            item.updated_at = datetime.now()

        return item.result if item and return_queue_item else item.task if item else None

    def get_item_count(self, queue_name: Optional[str] = None) -> int:
        """
        Get number of items in queue

        Args:
            queue_name: Optional target queue name

        Returns:
            Number of items
        """
        target_name = queue_name or self._name

        return sum(1 for item in self._items.get(target_name, {}).values())

    def get_item_status_count(
        self,
        status: QueueItemStatus,
        queue_name: Optional[str] = None
    ) -> int:
        """
        Get count of items by status

        Args:
            status: Status to filter by
            queue_name: Optional target queue name

        Returns:
            Number of items with given status
        """
        target_name = queue_name or self._name

        if target_name not in self._items:
            return 0

        return sum(
            1
            for item in self._items[target_name].values()
            if item.status == status
        )

    async def get_tasks_batch(
        self,
        batch_size: int,
        queue_name: Optional[str] = None
    ) -> List[Any]:
        """
        Get a batch of queue items for processing

        Args:
            batch_size: Number of items to retrieve
            queue_name: Optional target queue name

        Returns:
            List of queue items
        """
        queue_name = queue_name or self._name

        if queue_name not in self._queues:
            return []

        queue = self._queues[queue_name]
        results = []

        for _ in range(min(batch_size, 10)):  # Max 10 at a time
            try:
                # Get task
                task = await asyncio.wait_for(
                    queue.get(),
                    timeout=1.0
                )

                # Get item ID
                item_id = str(uuid.uuid4())

                # Create queue item wrapper
                queue_item = QueueItem(
                    item_id=item_id,
                    task=task,
                    metadata=self._metadata[queue_name],
                    status=QueueItemStatus.DEQUEUED,
                    created_at=datetime.now(),
                    updated_at=datetime.now()
                )

                self._items[queue_name][item_id] = queue_item
                results.append(queue_item)

            except asyncio.TimeoutError:
                break

        return results

    def clear_queue(self, queue_name: Optional[str] = None) -> int:
        """
        Clear all items from queue

        Args:
            queue_name: Optional target queue name

        Returns:
            Number of items removed
        """
        target_name = queue_name or self._name

        removed = 0

        if target_name in self._items:
            for item_id in list(self._items[target_name].keys()):
                item = self._items[target_name][item_id]
                if item.status in [QueueItemStatus.QUEUED, QueueItemStatus.RETRYING]:
                    removed += 1

        self._items[target_name].clear()

        return removed

    async def __aenter__(self):
        """Async context manager entry"""
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        """Async context manager exit"""
        # Cancel all running tasks
        for queue_name, task_list in list(self._processing.items()):
            for task in task_list:
                if not task.done():
                    task.cancel()

        self._processing.clear()

        # Put remaining tasks back in queue
        for queue_name in self._queues:
            try:
                while True:
                    task = self._queues[queue_name].get_nowait()
                    await self._queues[queue_name].put(task)
            except asyncio.QueueEmpty:
                pass

        return False