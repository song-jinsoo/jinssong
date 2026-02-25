"""
Circuit Breaker Pattern Implementation for Fault Tolerance

Based on Netflix Hystrix and Resilience4j implementations.
Provides thread-safe circuit breaker functionality with automatic recovery.
"""

import logging
import time
import threading
import functools
from enum import IntEnum
from typing import Callable, Any, Optional, Dict, TypeVar, Generic
from dataclasses import dataclass, field
from contextlib import contextmanager

# Configure logging
logger = logging.getLogger(__name__)


class CircuitState(IntEnum):
    """Circuit breaker states"""
    CLOSED = 0   # Normal operation, requests pass through
    OPEN = 1     # Circuit is open, requests fail fast
    HALF_OPEN = 2  # Testing recovery, limited requests allowed


class CircuitBreakerError(Exception):
    """Exception raised when circuit breaker is open"""
    pass


@dataclass
class CircuitBreakerMetrics:
    """Metrics for circuit breaker monitoring"""
    total_calls: int = 0
    total_failures: int = 0
    total_successes: int = 0
    consecutive_failures: int = 0
    consecutive_successes: int = 0
    request_count: int = 0
    last_failure_time: Optional[float] = None
    last_success_time: Optional[float] = None
    state_changed_at: float = field(default_factory=time.time)
    
    def to_dict(self) -> Dict[str, Any]:
        """Convert metrics to dictionary for database storage"""
        return {
            'total_calls': self.total_calls,
            'total_failures': self.total_failures,
            'total_successes': self.total_successes,
            'consecutive_failures': self.consecutive_failures,
            'consecutive_successes': self.consecutive_successes,
            'request_count': self.request_count,
            'last_failure_time': self.last_failure_time,
            'last_success_time': self.last_success_time,
            'state_changed_at': self.state_changed_at
        }


class CircuitBreaker:
    """
    Circuit Breaker implementation for fault tolerance.
    
    Manages state transitions between CLOSED, OPEN, and HALF_OPEN states
    to prevent cascading failures and allow automatic recovery.
    
    State Transitions:
    - CLOSED → OPEN: when consecutive_failures >= failure_threshold AND request_count > success_threshold
    - OPEN → HALF_OPEN: after timeout expires
    - HALF_OPEN → CLOSED: when successes >= success_threshold
    - HALF_OPEN → OPEN: when any failure occurs
    
    Example:
        cb = CircuitBreaker(
            failure_threshold=5,
            success_threshold=3,
            timeout=30,
            reset_timeout=60
        )
        
        try:
            result = cb.call(some_function, arg1, arg2)
        except CircuitBreakerError:
            result = fallback_function(arg1, arg2)
    """
    
    # Default configuration
    DEFAULT_FAILURE_THRESHOLD = 5
    DEFAULT_SUCCESS_THRESHOLD = 3
    DEFAULT_TIMEOUT = 30  # seconds
    DEFAULT_RESET_TIMEOUT = 60  # seconds
    
    def __init__(
        self,
        name: str = "default",
        failure_threshold: int = DEFAULT_FAILURE_THRESHOLD,
        success_threshold: int = DEFAULT_SUCCESS_THRESHOLD,
        timeout: int = DEFAULT_TIMEOUT,
        reset_timeout: int = DEFAULT_RESET_TIMEOUT,
        excluded_exceptions: tuple = (),
        record_exceptions: bool = True
    ):
        """
        Initialize circuit breaker.
        
        Args:
            name: Name for this circuit breaker instance
            failure_threshold: Number of consecutive failures to open circuit
            success_threshold: Number of successes needed to close circuit from half-open
            timeout: Time in seconds before attempting recovery
            reset_timeout: Time in seconds before transitioning from OPEN to HALF_OPEN
            excluded_exceptions: Exceptions that should not count as failures
            record_exceptions: Whether to record exceptions as failures
        """
        self.name = name
        self.failure_threshold = failure_threshold
        self.success_threshold = success_threshold
        self.timeout = timeout
        self.reset_timeout = reset_timeout
        self.excluded_exceptions = excluded_exceptions
        self.record_exceptions = record_exceptions
        
        # Thread-safe state management
        self._lock = threading.RLock()
        self._state = CircuitState.CLOSED
        self._metrics = CircuitBreakerMetrics()
        self._last_state_change = time.time()
        
        logger.info(
            f"CircuitBreaker '{name}' initialized with "
            f"failure_threshold={failure_threshold}, "
            f"success_threshold={success_threshold}, "
            f"timeout={timeout}s, reset_timeout={reset_timeout}s"
        )
    
    @property
    def state(self) -> CircuitState:
        """Get current circuit state with automatic transition checking"""
        with self._lock:
            if self._state == CircuitState.OPEN:
                # Check if reset timeout has expired
                if time.time() - self._last_state_change >= self.reset_timeout:
                    self._transition_to(CircuitState.HALF_OPEN)
            return self._state
    
    @property
    def failure_threshold(self) -> int:
        return self._failure_threshold
    
    @failure_threshold.setter
    def failure_threshold(self, value: int):
        if value <= 0:
            raise ValueError("failure_threshold must be positive")
        self._failure_threshold = value
    
    @property
    def success_threshold(self) -> int:
        return self._success_threshold
    
    @success_threshold.setter
    def success_threshold(self, value: int):
        if value <= 0:
            raise ValueError("success_threshold must be positive")
        self._success_threshold = value
    
    @property
    def timeout(self) -> int:
        return self._timeout
    
    @timeout.setter
    def timeout(self, value: int):
        if value <= 0:
            raise ValueError("timeout must be positive")
        self._timeout = value
    
    @property
    def reset_timeout(self) -> int:
        return self._reset_timeout
    
    @reset_timeout.setter
    def reset_timeout(self, value: int):
        if value <= 0:
            raise ValueError("reset_timeout must be positive")
        self._reset_timeout = value
    
    @property
    def total_failures(self) -> int:
        """Total number of failures since last reset"""
        with self._lock:
            return self._metrics.total_failures
    
    @property
    def consecutive_failures(self) -> int:
        """Current consecutive failure count"""
        with self._lock:
            return self._metrics.consecutive_failures
    
    @property
    def request_count(self) -> int:
        """Total number of requests since last reset"""
        with self._lock:
            return self._metrics.request_count
    
    @property
    def metrics(self) -> CircuitBreakerMetrics:
        """Get a copy of current metrics"""
        with self._lock:
            return CircuitBreakerMetrics(
                total_calls=self._metrics.total_calls,
                total_failures=self._metrics.total_failures,
                total_successes=self._metrics.total_successes,
                consecutive_failures=self._metrics.consecutive_failures,
                consecutive_successes=self._metrics.consecutive_successes,
                request_count=self._metrics.request_count,
                last_failure_time=self._metrics.last_failure_time,
                last_success_time=self._metrics.last_success_time,
                state_changed_at=self._metrics.state_changed_at
            )
    
    def _transition_to(self, new_state: CircuitState):
        """Transition to a new state"""
        old_state = self._state
        self._state = new_state
        self._last_state_change = time.time()
        self._metrics.state_changed_at = self._last_state_change
        
        logger.warning(
            f"CircuitBreaker '{self.name}' state transition: {old_state.name} → {new_state.name}"
        )
        
        # Emit alert for state changes
        self._emit_state_change_alert(old_state, new_state)
    
    def _emit_state_change_alert(self, old_state: CircuitState, new_state: CircuitState):
        """Emit alert for circuit state changes"""
        if new_state == CircuitState.OPEN:
            logger.error(
                f"CIRCUIT OPEN: '{self.name}' has opened after "
                f"{self._metrics.consecutive_failures} consecutive failures. "
                f"Requests will fail fast for {self.reset_timeout}s."
            )
        elif new_state == CircuitState.HALF_OPEN:
            logger.info(
                f"CIRCUIT HALF_OPEN: '{self.name}' is testing recovery. "
                f"allowing up to {self.success_threshold} test requests."
            )
        elif new_state == CircuitState.CLOSED:
            logger.info(
                f"CIRCUIT CLOSED: '{self.name}' has recovered. "
                f"Total failures during last cycle: {self._metrics.total_failures}"
            )
    
    def _is_excluded_exception(self, exception: Exception) -> bool:
        """Check if exception should be excluded from failure counting"""
        return isinstance(exception, self.excluded_exceptions)
    
    def record_success(self):
        """Record a successful call"""
        with self._lock:
            self._metrics.total_calls += 1
            self._metrics.total_successes += 1
            self._metrics.consecutive_successes += 1
            self._metrics.request_count += 1
            self._metrics.last_success_time = time.time()
            
            # Reset consecutive failures
            self._metrics.consecutive_failures = 0
            
            # Handle state transitions based on success
            if self._state == CircuitState.HALF_OPEN:
                if self._metrics.consecutive_successes >= self.success_threshold:
                    self._transition_to(CircuitState.CLOSED)
                    # Reset consecutive successes after transition
                    self._metrics.consecutive_successes = 0
            
            logger.debug(
                f"CircuitBreaker '{self.name}' recorded success. "
                f"State: {self._state.name}, "
                f"Consecutive successes: {self._metrics.consecutive_successes}"
            )
    
    def record_failure(self, exception: Optional[Exception] = None):
        """Record a failed call"""
        with self._lock:
            self._metrics.total_calls += 1
            self._metrics.total_failures += 1
            self._metrics.consecutive_failures += 1
            self._metrics.request_count += 1
            self._metrics.last_failure_time = time.time()
            
            # Reset consecutive successes
            self._metrics.consecutive_successes = 0
            
            # Determine if this failure should trigger state change
            should_record = (
                exception is None or 
                self.record_exceptions and not self._is_excluded_exception(exception)
            )
            
            if should_record:
                self._handle_failure_transition()
            
            logger.debug(
                f"CircuitBreaker '{self.name}' recorded failure. "
                f"State: {self._state.name}, "
                f"Consecutive failures: {self._metrics.consecutive_failures}"
            )
    
    def _handle_failure_transition(self):
        """Handle state transitions based on failure"""
        if self._state == CircuitState.CLOSED:
            # CLOSED → OPEN: when consecutive_failures >= failure_threshold 
            # AND request_count > success_threshold
            if (self._metrics.consecutive_failures >= self.failure_threshold and 
                self._metrics.request_count > self.success_threshold):
                self._transition_to(CircuitState.OPEN)
        
        elif self._state == CircuitState.HALF_OPEN:
            # HALF_OPEN → OPEN: any failure in half-open state
            self._transition_to(CircuitState.OPEN)
    
    def _can_execute(self) -> bool:
        """Check if execution is allowed"""
        current_state = self.state  # This triggers automatic transition checking
        return current_state != CircuitState.OPEN
    
    def call(
        self, 
        func: Callable, 
        *args, 
        fallback: Optional[Callable] = None,
        **kwargs
    ) -> Any:
        """
        Execute a function with circuit breaker protection.
        
        Args:
            func: Function to execute
            *args: Positional arguments for func
            fallback: Optional fallback function to call on failure
            **kwargs: Keyword arguments for func
            
        Returns:
            Result of func if successful, or fallback result if circuit is open
            
        Raises:
            CircuitBreakerError: If circuit is open and no fallback provided
        """
        if not self._can_execute():
            if fallback is not None:
                logger.info(f"CircuitBreaker '{self.name}' executing fallback (circuit open)")
                return fallback(*args, **kwargs)
            raise CircuitBreakerError(
                f"CircuitBreaker '{self.name}' is OPEN. "
                f"Will retry after {self.reset_timeout}s."
            )
        
        try:
            result = func(*args, **kwargs)
            self.record_success()
            return result
        except Exception as e:
            self.record_failure(e)
            if fallback is not None:
                logger.info(f"CircuitBreaker '{self.name}' executing fallback after error")
                return fallback(*args, **kwargs)
            raise
    
    async def call_async(
        self, 
        func: Callable, 
        *args, 
        fallback: Optional[Callable] = None,
        **kwargs
    ) -> Any:
        """
        Execute an async function with circuit breaker protection.
        
        Args:
            func: Async function to execute
            *args: Positional arguments for func
            fallback: Optional fallback async function to call on failure
            **kwargs: Keyword arguments for func
            
        Returns:
            Result of func if successful, or fallback result if circuit is open
            
        Raises:
            CircuitBreakerError: If circuit is open and no fallback provided
        """
        if not self._can_execute():
            if fallback is not None:
                logger.info(f"CircuitBreaker '{self.name}' executing fallback (circuit open)")
                return await fallback(*args, **kwargs)
            raise CircuitBreakerError(
                f"CircuitBreaker '{self.name}' is OPEN. "
                f"Will retry after {self.reset_timeout}s."
            )
        
        try:
            result = await func(*args, **kwargs)
            self.record_success()
            return result
        except Exception as e:
            self.record_failure(e)
            if fallback is not None:
                logger.info(f"CircuitBreaker '{self.name}' executing fallback after error")
                return await fallback(*args, **kwargs)
            raise
    
    def reset(self):
        """Reset circuit breaker to initial closed state"""
        with self._lock:
            self._state = CircuitState.CLOSED
            self._metrics = CircuitBreakerMetrics()
            self._last_state_change = time.time()
            logger.info(f"CircuitBreaker '{self.name}' has been reset")
    
    def force_open(self):
        """Force circuit breaker to open state"""
        with self._lock:
            self._transition_to(CircuitState.OPEN)
            logger.warning(f"CircuitBreaker '{self.name}' forced OPEN")
    
    def force_closed(self):
        """Force circuit breaker to closed state"""
        with self._lock:
            self._transition_to(CircuitState.CLOSED)
            logger.info(f"CircuitBreaker '{self.name}' forced CLOSED")
    
    @contextmanager
    def circuit(self, fallback: Optional[Callable] = None):
        """
        Context manager for circuit breaker.
        
        Example:
            with circuit_breaker.circuit(fallback=my_fallback):
                result = risky_operation()
        
        Args:
            fallback: Optional fallback function
        """
        if not self._can_execute():
            if fallback is not None:
                yield fallback()
                return
            raise CircuitBreakerError(f"CircuitBreaker '{self.name}' is OPEN")
        
        try:
            yield self
            self.record_success()
        except Exception as e:
            self.record_failure(e)
            if fallback is not None:
                yield fallback()
            else:
                raise
    
    def export_metrics(self) -> Dict[str, Any]:
        """
        Export metrics for database storage.
        
        Returns:
            Dictionary containing all metrics for storage
        """
        with self._lock:
            return {
                'name': self.name,
                'state': self._state.name,
                'failure_threshold': self.failure_threshold,
                'success_threshold': self.success_threshold,
                'timeout': self.timeout,
                'reset_timeout': self.reset_timeout,
                'metrics': self._metrics.to_dict()
            }
    
    def health_check(self) -> Dict[str, Any]:
        """
        Get health check information for observability integration.
        
        Returns:
            Dictionary with health status
        """
        with self._lock:
            is_healthy = self._state == CircuitState.CLOSED
            return {
                'name': self.name,
                'healthy': is_healthy,
                'state': self._state.name,
                'consecutive_failures': self._metrics.consecutive_failures,
                'total_failures': self._metrics.total_failures,
                'request_count': self._metrics.request_count,
                'last_failure_time': self._metrics.last_failure_time,
                'uptime_seconds': time.time() - self._metrics.state_changed_at
            }


# Global registry for circuit breakers
_circuit_breakers: Dict[str, CircuitBreaker] = {}
_registry_lock = threading.Lock()


def get_circuit_breaker(
    name: str,
    failure_threshold: int = CircuitBreaker.DEFAULT_FAILURE_THRESHOLD,
    success_threshold: int = CircuitBreaker.DEFAULT_SUCCESS_THRESHOLD,
    timeout: int = CircuitBreaker.DEFAULT_TIMEOUT,
    reset_timeout: int = CircuitBreaker.DEFAULT_RESET_TIMEOUT
) -> CircuitBreaker:
    """
    Get or create a named circuit breaker from the global registry.
    
    Args:
        name: Name of the circuit breaker
        failure_threshold: Failure threshold (only used if creating new)
        success_threshold: Success threshold (only used if creating new)
        timeout: Timeout (only used if creating new)
        reset_timeout: Reset timeout (only used if creating new)
        
    Returns:
        CircuitBreaker instance
    """
    with _registry_lock:
        if name not in _circuit_breakers:
            _circuit_breakers[name] = CircuitBreaker(
                name=name,
                failure_threshold=failure_threshold,
                success_threshold=success_threshold,
                timeout=timeout,
                reset_timeout=reset_timeout
            )
        return _circuit_breakers[name]


def reset_all_circuit_breakers():
    """Reset all circuit breakers in the global registry"""
    with _registry_lock:
        for cb in _circuit_breakers.values():
            cb.reset()
        _circuit_breakers.clear()


def circuit_breaker(
    name: Optional[str] = None,
    failure_threshold: int = CircuitBreaker.DEFAULT_FAILURE_THRESHOLD,
    success_threshold: int = CircuitBreaker.DEFAULT_SUCCESS_THRESHOLD,
    timeout: int = CircuitBreaker.DEFAULT_TIMEOUT,
    reset_timeout: int = CircuitBreaker.DEFAULT_RESET_TIMEOUT,
    fallback: Optional[Callable] = None,
    excluded_exceptions: tuple = ()
):
    """
    Decorator for adding circuit breaker protection to synchronous functions.
    
    Example:
        @circuit_breaker('my_service', failure_threshold=10, fallback=get_default_value)
        def risky_operation():
            return external_api_call()
    
    Args:
        name: Name for the circuit breaker (defaults to function name)
        failure_threshold: Number of failures before opening circuit
        success_threshold: Number of successes to close circuit
        timeout: Time before attempting recovery
        reset_timeout: Time in OPEN state before HALF_OPEN
        fallback: Fallback function to call on failure
        excluded_exceptions: Exceptions that don't count as failures
        
    Returns:
        Decorated function with circuit breaker protection
    """
    def decorator(func: Callable) -> Callable:
        cb_name = name or func.__name__
        
        # Get or create circuit breaker
        cb = get_circuit_breaker(
            cb_name,
            failure_threshold,
            success_threshold,
            timeout,
            reset_timeout
        )
        cb.excluded_exceptions = excluded_exceptions
        
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            return cb.call(func, *args, fallback=fallback, **kwargs)
        
        # Attach circuit breaker to function for access
        wrapper.circuit_breaker = cb
        wrapper.__doc__ = func.__doc__
        
        return wrapper
    
    return decorator


def async_circuit_breaker(
    name: Optional[str] = None,
    failure_threshold: int = CircuitBreaker.DEFAULT_FAILURE_THRESHOLD,
    success_threshold: int = CircuitBreaker.DEFAULT_SUCCESS_THRESHOLD,
    timeout: int = CircuitBreaker.DEFAULT_TIMEOUT,
    reset_timeout: int = CircuitBreaker.DEFAULT_RESET_TIMEOUT,
    fallback: Optional[Callable] = None,
    excluded_exceptions: tuple = ()
):
    """
    Decorator for adding circuit breaker protection to async functions.
    
    Example:
        @async_circuit_breaker('my_api', failure_threshold=5)
        async def fetch_data():
            return await external_api_call()
    
    Args:
        name: Name for the circuit breaker (defaults to function name)
        failure_threshold: Number of failures before opening circuit
        success_threshold: Number of successes to close circuit
        timeout: Time before attempting recovery
        reset_timeout: Time in OPEN state before HALF_OPEN
        fallback: Fallback async function to call on failure
        excluded_exceptions: Exceptions that don't count as failures
        
    Returns:
        Decorated async function with circuit breaker protection
    """
    def decorator(func: Callable) -> Callable:
        cb_name = name or func.__name__
        
        # Get or create circuit breaker
        cb = get_circuit_breaker(
            cb_name,
            failure_threshold,
            success_threshold,
            timeout,
            reset_timeout
        )
        cb.excluded_exceptions = excluded_exceptions
        
        @functools.wraps(func)
        async def wrapper(*args, **kwargs):
            return await cb.call_async(func, *args, fallback=fallback, **kwargs)
        
        # Attach circuit breaker to function for access
        wrapper.circuit_breaker = cb
        wrapper.__doc__ = func.__doc__
        
        return wrapper
    
    return decorator


# Type variable for generic decorator return type
F = TypeVar('F', bound=Callable)


__all__ = [
    'CircuitBreaker',
    'CircuitBreakerError',
    'CircuitBreakerMetrics',
    'CircuitState',
    'circuit_breaker',
    'async_circuit_breaker',
    'get_circuit_breaker',
    'reset_all_circuit_breakers',
]
