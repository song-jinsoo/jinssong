"""Retry pattern with exponential backoff for resilient operations"""

import logging
import random
import threading
import time
from contextlib import contextmanager
from functools import wraps
from typing import Any, Callable, Dict, List, Optional, Set, Type, TypeVar, Union

from core.base import BaseService, SystemConfig

logger = logging.getLogger(__name__)

# Type variable for generic function support
F = TypeVar('F', bound=Callable[..., Any])

# Thread-local storage for retry count tracking
_thread_local = threading.local()


class RetryMetrics:
    """Metrics tracking for retry operations"""
    
    def __init__(self):
        self.retry_count: int = 0
        self.total_delay_seconds: float = 0.0
        self.total_attempts: int = 0
        self.success_count: int = 0
        self.failure_count: int = 0
    
    @property
    def success_rate(self) -> float:
        """Calculate success rate percentage"""
        if self.total_attempts == 0:
            return 0.0
        return (self.success_count / self.total_attempts) * 100
    
    def record_retry(self, delay: float):
        """Record a retry attempt"""
        self.retry_count += 1
        self.total_delay_seconds += delay
    
    def record_success(self):
        """Record a successful attempt"""
        self.total_attempts += 1
        self.success_count += 1
    
    def record_failure(self):
        """Record a failed attempt"""
        self.total_attempts += 1
        self.failure_count += 1
    
    def reset(self):
        """Reset all metrics"""
        self.retry_count = 0
        self.total_delay_seconds = 0.0
        self.total_attempts = 0
        self.success_count = 0
        self.failure_count = 0
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary"""
        return {
            "retry_count": self.retry_count,
            "retry_delay_s": round(self.total_delay_seconds, 3),
            "success_rate": round(self.success_rate, 2),
            "total_attempts": self.total_attempts,
            "success_count": self.success_count,
            "failure_count": self.failure_count
        }


class RetryContext:
    """Context manager for retry operations with progress tracking"""
    
    def __init__(self, name: str, metrics: RetryMetrics):
        self.name = name
        self.metrics = metrics
        self.start_time: float = 0.0
    
    def __enter__(self):
        self.start_time = time.time()
        _thread_local.current_retry_context = self
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is None:
            self.metrics.record_success()
        else:
            self.metrics.record_failure()
        
        elapsed = time.time() - self.start_time
        logger.info(
            f"Retry context '{self.name}' completed in {elapsed:.3f}s - "
            f"metrics: {self.metrics.to_dict()}"
        )
        
        # Store in audit logs
        self._store_audit_log(elapsed, exc_type is None)
        
        if hasattr(_thread_local, 'current_retry_context'):
            delattr(_thread_local, 'current_retry_context')
        
        return False  # Don't suppress exceptions
    
    def _store_audit_log(self, elapsed: float, success: bool):
        """Store retry metrics in audit logs"""
        if not hasattr(_thread_local, 'audit_logs'):
            _thread_local.audit_logs = []
        
        audit_entry = {
            "context": self.name,
            "elapsed_s": round(elapsed, 3),
            "success": success,
            "metrics": self.metrics.to_dict()
        }
        _thread_local.audit_logs.append(audit_entry)
        logger.debug(f"Audit log stored: {audit_entry}")


class CircuitBreakerInterface:
    """Interface for circuit breaker integration (optional dependency)"""
    
    @staticmethod
    def is_available() -> bool:
        """Check if circuit breaker module is available"""
        try:
            from core.circuit_breaker import CircuitBreaker
            return True
        except ImportError:
            return False
    
    @staticmethod
    def is_circuit_open(circuit_breaker: Any = None) -> bool:
        """Check if circuit breaker is open (fail-fast)"""
        if circuit_breaker is None:
            return False
        
        try:
            if hasattr(circuit_breaker, 'state'):
                # Assuming CircuitBreaker has state property
                state = circuit_breaker.state
                # Check if state indicates OPEN/FORCED_OPEN
                if hasattr(state, 'name'):
                    return state.name in ('OPEN', 'FORCED_OPEN')
                return state in (1, 'OPEN', 'FORCED_OPEN')
        except Exception as e:
            logger.warning(f"Error checking circuit breaker state: {e}")
        
        return False


class RetryDecorator:
    """
    Retry decorator with exponential backoff pattern.
    
    Configurable parameters:
    - max_retries: Maximum number of retry attempts (default: 3)
    - initial_delay: Initial delay in seconds (default: 1.0)
    - max_delay: Maximum delay cap in seconds (default: 60.0)
    - backoff_factor: Exponential multiplier (default: 2.0)
    - jitter: Random jitter factor (default: 0.1 = 10%)
    - exceptions: Tuple of exceptions to retry on (default: (Exception,))
    - retry_if: Optional callable to determine if retry should occur
    - circuit_breaker: Optional circuit breaker for cascading failure handling
    - timeout: Optional timeout for each retry attempt in seconds
    - on_retry: Optional callback function called on each retry
    """
    
    # Class-level metrics shared across all decorated functions
    _global_metrics: Dict[str, RetryMetrics] = {}
    _lock = threading.Lock()
    
    def __init__(
        self,
        max_retries: int = 3,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        backoff_factor: float = 2.0,
        jitter: float = 0.1,
        exceptions: Union[Type[Exception], tuple] = (Exception,),
        retry_if: Optional[Callable[[Exception], bool]] = None,
        circuit_breaker: Any = None,
        timeout: Optional[float] = None,
        on_retry: Optional[Callable[[int, Exception], None]] = None,
        name: Optional[str] = None
    ):
        self.max_retries = max_retries
        self.initial_delay = initial_delay
        self.max_delay = max_delay
        self.backoff_factor = backoff_factor
        self.jitter = jitter
        self.exceptions = exceptions if isinstance(exceptions, tuple) else (exceptions,)
        self.retry_if = retry_if
        self.circuit_breaker = circuit_breaker
        self.timeout = timeout
        self.on_retry = on_retry
        self.name = name
        
        # Thread-local storage for per-thread retry counting
        self._thread_local = threading.local()
    
    def _calculate_delay(self, attempt: int) -> float:
        """
        Calculate exponential backoff delay with optional jitter.
        
        Formula: delay = min(initial_delay * (backoff_factor^n), max_delay)
        With jitter: delay = delay * (1 + random(-jitter, +jitter))
        """
        # Exponential backoff: initial_delay * (backoff_factor ^ attempt)
        delay = self.initial_delay * (self.backoff_factor ** attempt)
        
        # Cap at max_delay
        delay = min(delay, self.max_delay)
        
        # Add jitter for load distribution
        if self.jitter > 0:
            jitter_range = delay * self.jitter
            delay = delay + random.uniform(-jitter_range, jitter_range)
        
        # Ensure delay is non-negative
        delay = max(0, delay)
        
        return delay
    
    def _should_retry(self, exception: Exception) -> bool:
        """Determine if the exception should trigger a retry"""
        # Check if exception type matches
        if not isinstance(exception, self.exceptions):
            return False
        
        # Check custom retry condition
        if self.retry_if is not None:
            return self.retry_if(exception)
        
        return True
    
    def _check_circuit_breaker(self) -> bool:
        """Check if circuit breaker is open (fail-fast mode)"""
        if self.circuit_breaker is None:
            return False
        
        return CircuitBreakerInterface.is_circuit_open(self.circuit_breaker)
    
    def _get_thread_metrics(self, func_name: str) -> RetryMetrics:
        """Get or create metrics for current thread and function"""
        key = f"{func_name}_{threading.current_thread().ident}"
        
        if not hasattr(self._thread_local, 'metrics'):
            self._thread_local.metrics = RetryMetrics()
        
        return self._thread_local.metrics
    
    def _run_with_timeout(self, func: Callable, *args, **kwargs) -> Any:
        """Run function with optional timeout"""
        if self.timeout is None:
            return func(*args, **kwargs)
        
        result = [None]
        exception = [None]
        
        def target():
            try:
                result[0] = func(*args, **kwargs)
            except Exception as e:
                exception[0] = e
        
        thread = threading.Thread(target=target)
        thread.daemon = True
        thread.start()
        thread.join(timeout=self.timeout)
        
        if thread.is_alive():
            raise TimeoutError(f"Function {func.__name__} timed out after {self.timeout}s")
        
        if exception[0] is not None:
            raise exception[0]
        
        return result[0]
    
    def __call__(self, func: F) -> F:
        """Make the decorator callable"""
        return self.decorator(func)
    
    def decorator(self, func: F) -> F:
        """Main decorator implementation for sync functions"""
        func_name = func.__name__
        
        @wraps(func)
        def wrapper(*args, **kwargs):
            # Check circuit breaker first
            if self._check_circuit_breaker():
                logger.warning(
                    f"Circuit breaker is OPEN, skipping retry for {func_name}"
                )
                return func(*args, **kwargs)
            
            # Get thread-local metrics
            metrics = self._get_thread_metrics(func_name)
            last_exception = None
            
            for attempt in range(self.max_retries + 1):
                try:
                    # Run with optional timeout
                    if self.timeout:
                        result = self._run_with_timeout(func, *args, **kwargs)
                    else:
                        result = func(*args, **kwargs)
                    
                    # Success
                    if attempt > 0:
                        logger.info(
                            f"Retry successful for {func_name} on attempt {attempt}"
                        )
                    return result
                    
                except (KeyboardInterrupt, SystemExit):
                    # Graceful handling - don't retry on interruption
                    logger.warning(
                        f"Operation interrupted for {func_name}, not retrying"
                    )
                    raise
                    
                except Exception as e:
                    last_exception = e
                    
                    # Check if we should retry
                    if not self._should_retry(e):
                        logger.debug(
                            f"Exception {type(e).__name__} not retryable for {func_name}"
                        )
                        raise
                    
                    # Check if we have retries left
                    if attempt >= self.max_retries:
                        logger.error(
                            f"Max retries ({self.max_retries}) reached for {func_name}"
                        )
                        raise
                    
                    # Calculate delay
                    delay = self._calculate_delay(attempt)
                    metrics.record_retry(delay)
                    
                    # Log retry attempt
                    logger.warning(
                        f"Retry {attempt + 1}/{self.max_retries} for {func_name} "
                        f"after {delay:.3f}s - Error: {type(e).__name__}: {str(e)}"
                    )
                    
                    # Call on_retry callback
                    if self.on_retry:
                        try:
                            self.on_retry(attempt + 1, e)
                        except Exception as cb_err:
                            logger.warning(f"on_retry callback failed: {cb_err}")
                    
                    # Wait before retry
                    time.sleep(delay)
            
            # Should not reach here, but just in case
            if last_exception:
                raise last_exception
        
        # Store metrics globally for monitoring
        with self._lock:
            if func_name not in self._global_metrics:
                self._global_metrics[func_name] = RetryMetrics()
        
        return wrapper  # type: ignore
    
    def async_decorator(self, func: F) -> F:
        """Decorator implementation for async functions"""
        func_name = func.__name__
        
        @wraps(func)
        async def wrapper(*args, **kwargs):
            import asyncio
            
            # Check circuit breaker first
            if self._check_circuit_breaker():
                logger.warning(
                    f"Circuit breaker is OPEN, skipping retry for {func_name}"
                )
                return await func(*args, **kwargs)
            
            # Get thread-local metrics
            metrics = self._get_thread_metrics(func_name)
            last_exception = None
            
            for attempt in range(self.max_retries + 1):
                try:
                    # Run with optional timeout
                    if self.timeout:
                        result = await asyncio.wait_for(
                            func(*args, **kwargs),
                            timeout=self.timeout
                        )
                    else:
                        result = await func(*args, **kwargs)
                    
                    # Success
                    if attempt > 0:
                        logger.info(
                            f"Retry successful for {func_name} on attempt {attempt}"
                        )
                    return result
                    
                except (KeyboardInterrupt, SystemExit):
                    logger.warning(
                        f"Operation interrupted for {func_name}, not retrying"
                    )
                    raise
                    
                except asyncio.TimeoutError as e:
                    last_exception = e
                    if attempt >= self.max_retries:
                        logger.error(
                            f"Max retries ({self.max_retries}) reached for {func_name}"
                        )
                        raise
                    
                    delay = self._calculate_delay(attempt)
                    metrics.record_retry(delay)
                    
                    logger.warning(
                        f"Retry {attempt + 1}/{self.max_retries} for {func_name} "
                        f"after {delay:.3f}s - TimeoutError"
                    )
                    
                    await asyncio.sleep(delay)
                    
                except Exception as e:
                    last_exception = e
                    
                    if not self._should_retry(e):
                        logger.debug(
                            f"Exception {type(e).__name__} not retryable for {func_name}"
                        )
                        raise
                    
                    if attempt >= self.max_retries:
                        logger.error(
                            f"Max retries ({self.max_retries}) reached for {func_name}"
                        )
                        raise
                    
                    delay = self._calculate_delay(attempt)
                    metrics.record_retry(delay)
                    
                    logger.warning(
                        f"Retry {attempt + 1}/{self.max_retries} for {func_name} "
                        f"after {delay:.3f}s - Error: {type(e).__name__}: {str(e)}"
                    )
                    
                    if self.on_retry:
                        try:
                            self.on_retry(attempt + 1, e)
                        except Exception as cb_err:
                            logger.warning(f"on_retry callback failed: {cb_err}")
                    
                    await asyncio.sleep(delay)
            
            if last_exception:
                raise last_exception
        
        with self._lock:
            if func_name not in self._global_metrics:
                self._global_metrics[func_name] = RetryMetrics()
        
        return wrapper  # type: ignore


def retry(
    max_retries: int = 3,
    initial_delay: float = 1.0,
    max_delay: float = 60.0,
    backoff_factor: float = 2.0,
    jitter: float = 0.1,
    exceptions: Union[Type[Exception], tuple] = (Exception,),
    retry_if: Optional[Callable[[Exception], bool]] = None,
    circuit_breaker: Any = None,
    timeout: Optional[float] = None,
    on_retry: Optional[Callable[[int, Exception], None]] = None,
    name: Optional[str] = None
) -> Callable[[F], F]:
    """
    Retry decorator factory function.
    
    Usage:
        @retry(max_retries=5, initial_delay=0.1, exceptions=(ConnectionError, TimeoutError))
        def unreliable_operation():
            ...
    
    Args:
        max_retries: Maximum number of retry attempts (default: 3)
        initial_delay: Initial delay in seconds (default: 1.0)
        max_delay: Maximum delay cap in seconds (default: 60.0)
        backoff_factor: Exponential multiplier (default: 2.0)
        jitter: Random jitter factor (default: 0.1 = 10%)
        exceptions: Exception types to retry on (default: (Exception,))
        retry_if: Optional callable to determine if retry should occur
        circuit_breaker: Optional circuit breaker for cascading failure handling
        timeout: Optional timeout for each retry attempt
        on_retry: Optional callback called on each retry with (attempt, exception)
        name: Optional name for the retry context
    
    Returns:
        Decorated function with retry logic
    """
    decorator = RetryDecorator(
        max_retries=max_retries,
        initial_delay=initial_delay,
        max_delay=max_delay,
        backoff_factor=backoff_factor,
        jitter=jitter,
        exceptions=exceptions,
        retry_if=retry_if,
        circuit_breaker=circuit_breaker,
        timeout=timeout,
        on_retry=on_retry,
        name=name
    )
    return decorator.decorator


def async_retry(
    max_retries: int = 3,
    initial_delay: float = 1.0,
    max_delay: float = 60.0,
    backoff_factor: float = 2.0,
    jitter: float = 0.1,
    exceptions: Union[Type[Exception], tuple] = (Exception,),
    retry_if: Optional[Callable[[Exception], bool]] = None,
    circuit_breaker: Any = None,
    timeout: Optional[float] = None,
    on_retry: Optional[Callable[[int, Exception], None]] = None,
    name: Optional[str] = None
) -> Callable[[F], F]:
    """
    Async retry decorator factory function.
    
    Usage:
        @async_retry(max_retries=5, initial_delay=0.1)
        async def unreliable_async_operation():
            ...
    """
    decorator = RetryDecorator(
        max_retries=max_retries,
        initial_delay=initial_delay,
        max_delay=max_delay,
        backoff_factor=backoff_factor,
        jitter=jitter,
        exceptions=exceptions,
        retry_if=retry_if,
        circuit_breaker=circuit_breaker,
        timeout=timeout,
        on_retry=on_retry,
        name=name
    )
    return decorator.async_decorator


@contextmanager
def retry_context(
    name: str,
    max_retries: int = 3,
    initial_delay: float = 1.0,
    max_delay: float = 60.0,
    backoff_factor: float = 2.0,
    jitter: float = 0.1,
    exceptions: Union[Type[Exception], tuple] = (Exception,),
    retry_if: Optional[Callable[[Exception], bool]] = None,
    circuit_breaker: Any = None,
    timeout: Optional[float] = None
):
    """
    Context manager for retry operations with progress tracking.
    
    Usage:
        with retry_context("database_query", max_retries=5) as ctx:
            result = database.query(...)
            # Access ctx.metrics for retry statistics
    """
    metrics = RetryMetrics()
    context = RetryContext(name, metrics)
    
    yield context
    
    # Note: actual retry logic would be handled by the code inside the context
    # This provides the structure for tracking


class RetryService(BaseService):
    """
    Service for managing retry operations with centralized metrics.
    """
    
    def __init__(self, config: SystemConfig):
        super().__init__(config)
        self._metrics: Dict[str, RetryMetrics] = {}
    
    def get_metrics(self, func_name: str) -> Optional[RetryMetrics]:
        """Get retry metrics for a specific function"""
        return RetryDecorator._global_metrics.get(func_name)
    
    def get_all_metrics(self) -> Dict[str, Dict[str, Any]]:
        """Get all retry metrics"""
        return {
            name: metrics.to_dict()
            for name, metrics in RetryDecorator._global_metrics.items()
        }
    
    def reset_metrics(self, func_name: Optional[str] = None):
        """Reset metrics for a function or all functions"""
        if func_name:
            if func_name in RetryDecorator._global_metrics:
                RetryDecorator._global_metrics[func_name].reset()
        else:
            for metrics in RetryDecorator._global_metrics.values():
                metrics.reset()
    
    def execute_with_retry(
        self,
        func: Callable,
        *args,
        max_retries: int = 3,
        initial_delay: float = 1.0,
        max_delay: float = 60.0,
        backoff_factor: float = 2.0,
        jitter: float = 0.1,
        exceptions: Union[Type[Exception], tuple] = (Exception,),
        retry_if: Optional[Callable[[Exception], bool]] = None,
        circuit_breaker: Any = None,
        timeout: Optional[float] = None,
        **kwargs
    ) -> Any:
        """
        Execute a function with retry logic.
        
        This provides a programmatic way to apply retry logic without decorators.
        """
        decorator = RetryDecorator(
            max_retries=max_retries,
            initial_delay=initial_delay,
            max_delay=max_delay,
            backoff_factor=backoff_factor,
            jitter=jitter,
            exceptions=exceptions,
            retry_if=retry_if,
            circuit_breaker=circuit_breaker,
            timeout=timeout
        )
        
        wrapped = decorator.decorator(func)
        return wrapped(*args, **kwargs)
