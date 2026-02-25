"""Scheduler module for periodic task execution.

This module provides a robust scheduling system for executing periodic tasks,
including cron-like expressions, intervals, and task management.
"""

import asyncio
import logging
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Coroutine, TypeVar, Union
from uuid import uuid4
import threading
from dataclasses import dataclass
from weakref import WeakSet

from .logger import setup_logger

logger = setup_logger(__name__)

T = TypeVar('T')


class TaskStatus(str, Enum):
    """Task status enum"""
    PENDING = "pending"
    SCHEDULED = "scheduled"
    RUNNING = "running"
    FAILED = "failed"
    COMPLETED = "completed"
    CANCELLED = "cancelled"


class ScheduleStrategy(str, Enum):
    """Schedule execution strategy"""
    INTERVAL = "interval"
    CRON = "cron"
    ONCE = "once"
    DAILY = "daily"
    HOURLY = "hourly"
    MINUTELY = "minutely"


@dataclass(frozen=True)
class ScheduledTask:
    """Scheduling task information"""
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