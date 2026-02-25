import asyncio
import logging
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, TypeVar, Union
from uuid import uuid4
import threading
from dataclasses import dataclass

from .logger import setup_logger

logger = setup_logger(__name__)


class TaskStatus(str, Enum):
    PENDING = "pending"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    FAILED = "failed"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class ScheduleStrategy(str, Enum):
    INTERVAL = "interval"
    CRON = "cron"
    ONCE = "once"
    DAILY = "daily"
    HOURLY = "hourly"
    MINUTELY = "minutely"


@dataclass
class ScheduledTask:
    task_id: str
    name: str
    callback: Callable[..., Any]
    status: TaskStatus
    next_run: Optional[datetime] = None
    last_run: Optional[datetime] = None
    total_runs: int = 0
    success_count: int = 0
    failure_count: int = 0
    schedule_strategy: Optional[ScheduleStrategy] = ScheduleStrategy.INTERVAL
    interval_seconds: Optional[float] = None
    cron_expression: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    max_runs: Optional[int] = None
    args: tuple = ()
    kwargs: Union[dict, None] = None
    error_message: Optional[str] = None
    retry_on_failure: bool = False
    retry_count: int = 0
    max_retries: int = 0


class Scheduler:
    def __init__(self):
        self._tasks: Dict[str, ScheduledTask] = {}
        self._running: bool = False
        self._lock: threading.Lock = threading.Lock()
        self._task_queue: asyncio.Queue = asyncio.Queue()
        self._logger = logger

    def add_task(
        self,
        callback: Callable[..., Any],
        name: str = "",
        retry_on_failure: bool = False,
        max_retries: int = 0,
        status: TaskStatus = TaskStatus.PENDING,
        task_id: Optional[str] = None,
        interval_seconds: Optional[float] = None,
        cron_expression: Optional[str] = None,
        start_time: Optional[datetime] = None,
        end_time: Optional[datetime] = None,
        max_runs: Optional[int] = None,
        args: tuple = (),
        kwargs: Union[dict, None] = None
    ) -> ScheduledTask:
        task_id = task_id or uuid4().hex

        schedule_strategy = ScheduleStrategy.ONCE
        if interval_seconds is not None:
            schedule_strategy = ScheduleStrategy.INTERVAL
        elif cron_expression is not None:
            schedule_strategy = ScheduleStrategy.CRON

        self._tasks[task_id] = ScheduledTask(
            task_id=task_id,
            name=name,
            callback=callback,
            status=status,
            interval_seconds=interval_seconds,
            cron_expression=cron_expression,
            start_time=start_time,
            end_time=end_time,
            max_runs=max_runs,
            args=args,
            kwargs=kwargs,
            schedule_strategy=schedule_strategy,
            retry_on_failure=retry_on_failure,
            max_retries=max_retries
        )

        logger.info(f"Added task: {name} (id: {task_id})")
        return self._tasks[task_id]

    def remove_task(self, task_id: str) -> bool:
        with self._lock:
            if task_id in self._tasks:
                del self._tasks[task_id]
                logger.info(f"Removed task: {task_id}")
                return True
        return False

    def get_task(self, task_id: str) -> Optional[ScheduledTask]:
        return self._tasks.get(task_id)

    def list_tasks(self) -> List[ScheduledTask]:
        return list(self._tasks.values())

    def _schedule_next_run(self, task: ScheduledTask) -> None:
        now = datetime.now()

        if task.schedule_strategy == ScheduleStrategy.INTERVAL:
            if task.interval_seconds and task.interval_seconds > 0:
                next_run = now + timedelta(seconds=task.interval_seconds)
        elif task.schedule_strategy == ScheduleStrategy.CRON:
            next_run = now
        elif task.schedule_strategy == ScheduleStrategy.DAILY:
            next_run = now.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        elif task.schedule_strategy == ScheduleStrategy.HOURLY:
            next_run = now.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        elif task.schedule_strategy == ScheduleStrategy.MINUTELY:
            next_run = now.replace(second=0, microsecond=0) + timedelta(minutes=1)
        else:
            return

        self._tasks[task.task_id] = ScheduledTask(
            task_id=task.task_id,
            name=task.name,
            callback=task.callback,
            status=task.status,
            next_run=next_run,
            last_run=task.last_run,
            total_runs=task.total_runs,
            success_count=task.success_count,
            failure_count=task.failure_count,
            schedule_strategy=task.schedule_strategy,
            interval_seconds=task.interval_seconds,
            cron_expression=task.cron_expression,
            start_time=task.start_time,
            end_time=task.end_time,
            max_runs=task.max_runs,
            args=task.args,
            kwargs=task.kwargs,
            error_message=task.error_message,
            retry_on_failure=task.retry_on_failure,
            retry_count=task.retry_count,
            max_retries=task.max_retries
        )

    async def execute_task(self, task: ScheduledTask) -> None:
        with self._lock:
            task.status = TaskStatus.RUNNING
            task.last_run = datetime.now()
            logger.info(f"Executing task: {task.name} (id: {task.task_id})")

        try:
            asyncio.ensure_future(task.callback(*task.args, **(task.kwargs or {})))
            task.success_count += 1

            with self._lock:
                task.total_runs += 1
                task.retry_count = 0

            logger.info(f"Task completed successfully: {task.name}")
        except Exception as e:
            task.failure_count += 1
            task.error_message = str(e)
            task.retry_count += 1

            with self._lock:
                task.total_runs += 1

            logger.error(f"Task failed: {task.name} (error: {str(e)})")

            if task.retry_on_failure and task.retry_count <= task.max_retries:
                asyncio.ensure_future(self.execute_task(task))
            else:
                with self._lock:
                    task.status = TaskStatus.FAILED if task.retry_count > task.max_retries else TaskStatus.PENDING

    async def run(self) -> None:
        self._running = True
        logger.info("Scheduler started")

        while self._running:
            now = datetime.now()
            tasks_to_execute = []

            with self._lock:
                for task in self._tasks.values():
                    if task.next_run is not None and task.next_run <= now:
                        tasks_to_execute.append(task)

            for task in tasks_to_execute:
                if self._running:
                    asyncio.ensure_future(self.execute_task(task))

            await asyncio.sleep(1)

    def stop(self) -> None:
        self._running = False
        logger.info("Scheduler stopped")

    @property
    def is_running(self) -> bool:
        return self._running
